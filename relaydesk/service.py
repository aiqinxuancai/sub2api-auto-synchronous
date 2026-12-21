from __future__ import annotations

import copy
import csv
import hashlib
import io
import json
import logging
import re
import secrets
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from sync_sub2api import (DEFAULT_ACCOUNT_CONCURRENCY, DEFAULT_PRICE_SYNC_PLATFORMS, DEFAULT_PROVIDERS_MIN_GROUPS,
                          LOG, PROGRESS, APIError, CancellationToken, Client, Config, JobCancelled, State, SyncError,
                          Synchronizer, account_concurrency, canonical_endpoint, check_cancelled, normalize_base,
                          platform_limits, select_usable, set_cancel_token, state_lock, write_private_json)
from provider_ranking import PLATFORMS

from .storage import Store
from .usage import member_usage, usage_window
from .configuration import SECRET_FIELDS
from .low_cost import BestSourceSelector, LowCostSelector
from .rules import (CADENCE, DEFAULTS, LEGACY_SETTINGS, normalize_rules, rule_key, rule_label,
                    stable_rules, without_live_fields)
from .scoring import DEFAULT_WEIGHTS

SECRETS = SECRET_FIELDS
DEFAULT_UPSTREAM_BASE = "https://upstream.example.com"
DEFAULT_TARGET_BASE = "http://127.0.0.1:8080"
GROUP_EXISTS_BACKOFF_MINUTES = 15
# Platform -> top N to sync (0 = no limit), the user's preferred-group rules, and platforms billed at upstream prices.
SELECTION_DEFAULTS = {"sync_platform_limits": {"openai": 0}, "stable_groups": [],
                      "price_sync_platforms": list(DEFAULT_PRICE_SYNC_PLATFORMS)}
SELECTORS = {"low_cost": LowCostSelector, "best_source": BestSourceSelector}
# Settings replaced by the composite score, renamed (`concurrency` → `account_concurrency`), or folded into
# `sync_platform_limits` and `stable_groups`; removed from config.json on startup.
OBSOLETE_SETTINGS = {"low_cost_rank_hours", "low_cost_rate_check_enabled", "low_cost_rate_check_minutes",
                     "low_cost_rate_rise_percent", "concurrency", "sync_platforms", "sync_top_n", "sync_top_scope",
                     *LEGACY_SETTINGS}
# selected：左侧勾选的成员（勾选了管理员也会包含）；all_members：所有成员含以后新增；
# all_employees：所有成员含以后新增，但不包括管理员。
QUOTA_SCOPES = {"selected", "all_members", "all_employees"}
LIVE_SETTINGS = {"sync_enabled", "interval_minutes"}


def _normalized_saved_base(value, name):
    try:
        return normalize_base(value, name)[0]
    except SyncError:
        return value  # Invalid legacy URLs can be repaired by a subsequent save.


def default_settings():
    return {
        **copy.deepcopy(SELECTION_DEFAULTS),
        "upstream_base": DEFAULT_UPSTREAM_BASE, "upstream_identity_base": "",
        "target_base": DEFAULT_TARGET_BASE, "target_identity_base": "", "target_key_prefix": "",
        "upstream_email": "", "target_email": "", **{key: "" for key in SECRETS},
        "upstream_auth_mode": "login", "target_auth_mode": "key",
        "interval_minutes": 30, "prefix": "upstream-", "rate_factor": 1.0, "group_ids": [],
        "sync_accounts": True, "auto_create_keys": True, "account_concurrency": DEFAULT_ACCOUNT_CONCURRENCY,
        "priority": 50,
        "timeout": 30, "providers_path": "/api/v2/public/providers", "max_new_keys": 50,
        "providers_min_groups": DEFAULT_PROVIDERS_MIN_GROUPS,
        "disable_unavailable": False, "request_interval": 1.1, "sync_enabled": False,
    }


def quota_rule_normalized(rule):
    """Map the legacy scope/include_admins pair onto the explicit three-way scope."""
    rule = dict(rule)
    include_admins = rule.pop("include_admins", None)
    if rule.get("scope") == "all":
        rule["scope"] = "all_members" if include_admins is True else "all_employees"
    return rule


def _quota_rule_signature(rule):
    normalized = quota_rule_normalized(rule)
    return (normalized.get("timezone"), normalized.get("amount"), normalized.get("scope"),
            tuple(sorted(set(normalized.get("user_ids") or []))))


def quota_targets(rule, users):
    scope = quota_rule_normalized(rule)["scope"]
    # 旧版任务载荷（升级前已排队/待重试）在 selected 范围下也会排除管理员，保持原语义。
    legacy_skip_admins = scope == "selected" and "include_admins" in rule and rule["include_admins"] is not True
    if scope == "all_members":
        return list(users)
    if scope == "all_employees":
        return [user for user in users if user.get("role") != "admin"]
    selected = set(rule.get("user_ids") or [])
    return [user for user in users if user["id"] in selected
            and not (legacy_skip_admins and user.get("role") == "admin")]


def utcnow():
    return datetime.now(timezone.utc)


def next_month(now: datetime, zone: str) -> datetime:
    local = now.astimezone(ZoneInfo(zone))
    year, month = (local.year + 1, 1) if local.month == 12 else (local.year, local.month + 1)
    return datetime(year, month, 1, tzinfo=ZoneInfo(zone)).astimezone(timezone.utc)


def amount(value, name="额度"):
    try:
        number = Decimal(str(value))
        if not number.is_finite() or number < 0 or number > 100000000:
            raise ValueError
        return float(number.quantize(Decimal("0.000001")))
    except Exception:
        raise SyncError(f"{name}必须是 0–100000000 之间的金额") from None


def email_address(value):
    value = str(value).strip().lower()
    if len(value) > 254 or not re.fullmatch(r"[^\s@,]+@[^\s@,]+\.[^\s@,]+", value):
        raise SyncError("请填写有效的邮箱地址")
    return value


class JobsBusyError(SyncError):
    """Raised when saving non-live settings while background jobs are still running or queued."""

    def __init__(self, message: str, active_jobs: list[dict]):
        super().__init__(message)
        self.active_jobs = active_jobs


class MemoryState:
    def __init__(self):
        self.data = {"sessions": {}, "groups": {}}

    def save(self):
        pass


class JobLogHandler(logging.Handler):
    def __init__(self, service):
        super().__init__(logging.INFO)
        self.service = service

    def emit(self, record):
        job_id = getattr(self.service.context, "job_id", None)
        if not job_id:
            return
        if record.name == PROGRESS.name:
            if hasattr(record, "progress"):
                self.service.progress(**record.progress)
            else:
                self.service.track(job_id, request=record.request, request_at=time.time())
        else:
            self.service.log(record.levelname, record.getMessage(), job_id)


class Service:
    def __init__(self, directory: Path, start_scheduler=True):
        self.directory = directory.resolve()
        self.store = Store(self.directory)
        self.context = threading.local()
        self.save_drain_lock = threading.Lock()
        self.settings_lock = threading.RLock()
        self.pending_lock = threading.Lock()
        self.idle_condition = threading.Condition(self.pending_lock)
        self.draining = False
        self.closing = False
        self.pending_kinds = set()
        self.busy = set()
        self.job_cancels: dict[str, CancellationToken] = {}
        self.cancelled_jobs: set[str] = set()
        self.active_meta: dict[str, dict] = {}
        self.live = {}  # job id -> what the running job is doing now (step, item counts, pending request)
        self.pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="flow-worker")
        self.stop = threading.Event()
        self.scheduler_thread = None
        self.handler = JobLogHandler(self)
        logging.getLogger("sub2api-sync").addHandler(self.handler)
        logging.getLogger("sub2api-sync").setLevel(logging.INFO)
        PROGRESS.addHandler(self.handler)
        recoverable = self.store.recover_jobs()
        if self.store.get("config") is None:
            self._initialize_config()
        values = self.store.get("config")
        had_identity_field = "upstream_identity_base" in values
        had_target_identity_field = "target_identity_base" in values
        identity_base = values.get("upstream_identity_base", "")
        target_identity_base = values.get("target_identity_base", "")
        target_key_prefix = values.get("target_key_prefix", "")
        migrated = {key: value for key, value in {**copy.deepcopy(SELECTION_DEFAULTS), **values,
                                                   "upstream_identity_base": identity_base if isinstance(identity_base, str) else "",
                                                   "target_identity_base": target_identity_base if isinstance(target_identity_base, str) else "",
                                                   "target_key_prefix": target_key_prefix if isinstance(target_key_prefix, str) else "",
                                                   "disable_unavailable": False,
                                                   "account_concurrency": account_concurrency(values),
                                                   "providers_min_groups": values.get("providers_min_groups", DEFAULT_PROVIDERS_MIN_GROUPS),
                                                   "sync_platform_limits": platform_limits(values),
                                                   "stable_groups": stable_rules(values)}.items()
                    if key not in OBSOLETE_SETTINGS}
        auto_adopted = None
        if (not had_identity_field and not migrated["upstream_identity_base"]
                and migrated.get("upstream_base") != DEFAULT_UPSTREAM_BASE
                and self._has_matching_group_exists_failure(migrated)):
            info = self.upstream_identity_info(migrated)
            if not info["has_routes"] and len(info["candidates"]) == 1:
                auto_adopted = info["candidates"][0]
                now = time.time()
                if migrated.get("sync_enabled"):
                    self.store.put("sync_schedule", {"next_run": now})
                for key, rule in self._rules(migrated).items():
                    if rule["enabled"]:
                        self._schedule_stable_now(key, rule, now)
                migrated["upstream_identity_base"] = auto_adopted["identity_base"]
        auto_adopted_target = None
        if (not had_target_identity_field and not migrated["target_identity_base"]
                and migrated.get("target_base") != DEFAULT_TARGET_BASE):
            target_info = self.target_identity_info(migrated)
            if not target_info["has_keys"]:
                # Require verified local_group_id overlap on the same upstream identity before auto-adopting;
                # unverified candidates remain available for explicit one-click recovery in the Web UI.
                matched = [row for row in target_info["candidates"]
                           if row["matched_groups"] > 0 and row["keys"] > 0 and not row.get("upstream_identity_base")]
                if len(matched) == 1:
                    auto_adopted_target = matched[0]
            if auto_adopted_target is not None:
                now = time.time()
                if migrated.get("sync_enabled"):
                    self.store.put("sync_schedule", {"next_run": now})
                for key, rule in self._rules(migrated).items():
                    if rule["enabled"]:
                        self._schedule_stable_now(key, rule, now)
                # Preserve any pending monthly retry saved under the pre-adoption access URL.
                pending_retry = self.store.get("quota_retry")
                if (isinstance(pending_retry, dict) and pending_retry.get("target_base")
                        and _normalized_saved_base(pending_retry["target_base"], "TARGET_BASE_URL")
                        == _normalized_saved_base(migrated.get("target_base"), "TARGET_BASE_URL")):
                    self.store.put("quota_retry", {**pending_retry, "target_base": auto_adopted_target["identity_base"]})
                migrated["target_identity_base"] = auto_adopted_target["identity_base"]
        if migrated != values:
            self.store.put("config", migrated)
        if auto_adopted is not None:
            self.log("INFO", f"升级迁移：检测到 409 重名冲突，已自动沿用原上游站点身份 "
                             f"{auto_adopted['identity_base']}（含 {auto_adopted['groups']} 个普通分组、"
                             f"{auto_adopted['stable_groups']} 个优选分组）")
        if auto_adopted_target is not None:
            self.log("INFO", f"升级迁移：检测到本地站点地址变更导致历史 Key 未关联，已自动沿用原本地站点身份 "
                             f"{auto_adopted_target['identity_base']}（含 {auto_adopted_target['keys']} 个上游 Key、"
                             f"{auto_adopted_target['groups']} 个普通分组）")
        # Older releases queued removed rules for disabling; retire that work without touching routes.
        for key in self.store.get("stable_retired", []):
            if key not in self._rules(migrated):
                self.store.put(key, None)
                self.store.put(key + "_schedule", None)
        self.store.put("stable_retired", [])
        for strategy in DEFAULTS:
            # Status and schedule of the fixed OpenAI groups move under their rule key.
            for suffix in ("", "_schedule"):
                legacy, key = strategy + suffix, rule_key({"strategy": strategy, "platform": "openai"}) + suffix
                if self.store.get(legacy) is not None:
                    if self.store.get(key) is None:
                        self.store.put(key, self.store.get(legacy))
                    self.store.put(legacy, None)
        if self.store.get("quota_rule") is None:
            self.store.put("quota_rule", {"enabled": False, "timezone": "Asia/Shanghai",
                                          "amount": 100, "scope": "selected", "user_ids": [],
                                          "next_run_at": None})
        stored_rule = self.store.get("quota_rule")
        if quota_rule_normalized(stored_rule) != stored_rule:
            self.store.put("quota_rule", quota_rule_normalized(stored_rule))
        if self.store.get("config_revision") is None:
            self.store.put("config_revision", secrets.token_hex(8))
        if self.store.get("quota_rule_version") is None:
            self.store.put("quota_rule_version", secrets.token_hex(8))
        if self.store.get("target_epoch") is None:
            self.store.put("target_epoch", secrets.token_hex(8))
        for job_id in recoverable:
            payload = self.store.job_payload(job_id)
            self.busy.add(job_id)
            self.pending_kinds.add("quota_reset")
            self.job_cancels[job_id] = CancellationToken()
            self.active_meta[job_id] = {"id": job_id, "kind": "quota_reset", "created": time.time()}
            self.store.set_job(job_id, "queued")
            self.pool.submit(self._run_job, job_id, "quota_reset", payload)
        if start_scheduler:
            self.scheduler_thread = threading.Thread(target=self._scheduler, daemon=True)
            self.scheduler_thread.start()

    def close(self):
        self.stop.set()
        with self.pending_lock:
            self.closing = True
            self.draining = True
            tokens = []
            for job_id in list(self.busy):
                self.cancelled_jobs.add(job_id)
                token = self.job_cancels.get(job_id)
                if token is not None:
                    tokens.append(token)
        for token in tokens:
            token.cancel("服务正在关闭，任务已停止")
        if self.scheduler_thread:
            self.scheduler_thread.join(timeout=3)
        self.pool.shutdown(wait=True, cancel_futures=True)
        with self.pending_lock:
            leftover = [(job_id, (self.active_meta.get(job_id) or {}).get("kind")) for job_id in self.busy]
            self.busy.clear()
            self.pending_kinds.clear()
            self.job_cancels.clear()
            self.cancelled_jobs.clear()
            self.active_meta.clear()
            for job_id, kind in leftover:
                # Leave queued quota_reset rows in 'queued' so restart recovery resumes scheduled monthly resets.
                if kind == "quota_reset":
                    continue
                try:
                    self.store.set_job(job_id, "interrupted", error="服务正在关闭，任务已停止")
                except Exception as exc:
                    logging.getLogger("flow").error("Job %s shutdown persistence failed: %s", job_id, type(exc).__name__)
            self.idle_condition.notify_all()
        logging.getLogger("sub2api-sync").removeHandler(self.handler)
        PROGRESS.removeHandler(self.handler)

    def _initialize_config(self):
        self.store.put("config", default_settings())
        self.store.put("sync_schedule", {"next_run": time.time() + 1800})
        self.log("INFO", "已创建本地配置文件，请在 Web 保存站点连接与同步规则")

    def config(self, values=None):
        values = values or getattr(self.context, "settings", None) or self.store.get("config")
        return Config.from_web(values, self.directory)

    def public_config(self):
        values = self.store.get("config")
        return {**{key: value for key, value in values.items() if key not in SECRETS},
                "secrets_set": {key: bool(values.get(key)) for key in SECRETS}}

    def merge_config(self, patch, *, validate_config=True):
        values = self.store.get("config")
        old_identity = values["upstream_identity_base"]
        old_target_identity = values.get("target_identity_base", "")
        for key, value in patch.items():
            if key not in values:
                raise SyncError(f"未知配置项：{key}")
            if key in SECRETS and value == "":
                continue
            values[key] = value
        for key in ("interval_minutes", "account_concurrency", "timeout", "max_new_keys", "priority", "providers_min_groups"):
            if isinstance(values[key], bool) or not isinstance(values[key], int):
                raise SyncError("周期、并发和数量必须为整数")
        if not 1 <= values["interval_minutes"] <= 1440:
            raise SyncError("同步周期应在 1–1440 分钟之间")
        if not 1 <= values["account_concurrency"] <= 10000:
            raise SyncError("转发账号并发应在 1–10000 之间")
        if not 1 <= values["timeout"] <= 120:
            raise SyncError("请求超时应在 1–120 秒之间")
        if not 0 <= values["max_new_keys"] <= 1000 or not 0 <= values["priority"] <= 10000:
            raise SyncError("新增 Key 数量或优先级超出范围")
        limits = values["sync_platform_limits"]
        if not isinstance(limits, dict) or any(platform not in PLATFORMS for platform in limits):
            raise SyncError("请选择有效的平台")
        if any(type(limit) is not int or not 0 <= limit <= 10000 for limit in limits.values()):
            raise SyncError("每个平台的同步前 N 个应在 0–10000 之间，0 表示不限制")
        values["sync_platform_limits"] = {platform: limits[platform] for platform in PLATFORMS if platform in limits}
        values["stable_groups"] = normalize_rules(values["stable_groups"])
        priced = values["price_sync_platforms"]
        if not isinstance(priced, list) or any(not isinstance(item, str) or item not in PLATFORMS for item in priced):
            raise SyncError("请选择有效的价格同步平台")
        values["price_sync_platforms"] = [platform for platform in PLATFORMS if platform in priced]
        if not isinstance(values["group_ids"], list) or any(
                type(item) is not int or item <= 0 for item in values["group_ids"]):
            raise SyncError("分组 ID 必须为正整数列表")
        for key in ("sync_enabled", "sync_accounts", "auto_create_keys", "disable_unavailable"):
            if type(values[key]) is not bool:
                raise SyncError(f"{key} 必须为开关值")
        values["disable_unavailable"] = False  # Legacy clients cannot re-enable destructive cleanup.
        for key in SECRETS | {"upstream_base", "upstream_identity_base", "target_base", "target_identity_base",
                              "target_key_prefix", "upstream_email", "target_email", "prefix", "providers_path"}:
            if not isinstance(values[key], str):
                raise SyncError("地址与凭据必须为文本")
        values["upstream_identity_base"] = values["upstream_identity_base"].strip()
        values["target_identity_base"] = values["target_identity_base"].strip()
        values["target_key_prefix"] = values["target_key_prefix"].strip().lower()
        if values["target_key_prefix"] and not re.fullmatch(r"[0-9a-f]{12}", values["target_key_prefix"]):
            raise SyncError("原本地 Key 前缀必须为 12 位小写十六进制字符")
        if not isinstance(values["upstream_auth_mode"], str) or not isinstance(values["target_auth_mode"], str) or values["upstream_auth_mode"] not in {"login", "session"} or values["target_auth_mode"] not in {"key", "login", "session"}:
            raise SyncError("认证方式无效")
        values["rate_factor"] = amount(values["rate_factor"], "倍率系数")
        values["request_interval"] = amount(values["request_interval"], "请求间隔")
        if values["request_interval"] > 60:
            raise SyncError("请求间隔不能超过 60 秒")
        if not values["providers_path"].startswith("/") or values["providers_path"].startswith("//"):
            raise SyncError("监测接口必须是站点内的路径")
        if old_identity and values["upstream_identity_base"] and "target_base" in patch:
            _, target_api = normalize_base(values["target_base"], "TARGET_BASE_URL")
            identity_base, identity_api = normalize_base(values["upstream_identity_base"], "UPSTREAM_IDENTITY_BASE_URL")
            if (identity_base == _normalized_saved_base(old_identity, "UPSTREAM_IDENTITY_BASE_URL")
                    and canonical_endpoint(identity_api) == canonical_endpoint(target_api)):
                # Moving the target to the old upstream URL clears the inherited identity.
                values["upstream_identity_base"] = ""
        if old_target_identity and values["target_identity_base"] and "upstream_base" in patch:
            _, upstream_api = normalize_base(values["upstream_base"], "UPSTREAM_BASE_URL")
            t_identity_base, t_identity_api = normalize_base(values["target_identity_base"], "TARGET_IDENTITY_BASE_URL")
            if (t_identity_base == _normalized_saved_base(old_target_identity, "TARGET_IDENTITY_BASE_URL")
                    and canonical_endpoint(t_identity_api) == canonical_endpoint(upstream_api)):
                values["target_identity_base"] = ""
        if validate_config:
            normalized = self.config(values)
            values["upstream_base"], values["target_base"] = normalized.upstream_base, normalized.target_base
            values["upstream_identity_base"] = normalized.upstream_identity_base
            values["target_identity_base"] = normalized.target_identity_base
            values["target_key_prefix"] = normalized.target_key_prefix
        else:
            values["upstream_base"], _ = normalize_base(values["upstream_base"], "UPSTREAM_BASE_URL")
            values["target_base"], _ = normalize_base(values["target_base"], "TARGET_BASE_URL")
            if values["upstream_identity_base"]:
                values["upstream_identity_base"], _ = normalize_base(
                    values["upstream_identity_base"], "UPSTREAM_IDENTITY_BASE_URL")
                if values["upstream_identity_base"] == values["upstream_base"]:
                    values["upstream_identity_base"] = ""
            if values["target_identity_base"]:
                values["target_identity_base"], _ = normalize_base(
                    values["target_identity_base"], "TARGET_IDENTITY_BASE_URL")
                if values["target_identity_base"] == values["target_base"]:
                    values["target_identity_base"] = ""
        return values

    def _active_jobs_locked(self):
        jobs = []
        for job_id in self.busy:
            meta = self.active_meta.get(job_id, {})
            live = self.live.get(job_id)
            running = live is not None
            entry = {
                "id": job_id,
                "kind": meta.get("kind", "sync"),
                "status": "running" if running else "queued",
                "created": meta.get("created", 0.0),
            }
            if meta.get("platform"):
                entry["platform"] = meta["platform"]
            if running and live.get("step"):
                entry["step"] = live["step"]
            jobs.append(entry)
        jobs.sort(key=lambda item: (0 if item["status"] == "running" else 1, item["created"]))
        return [{key: value for key, value in item.items() if key != "created"} for item in jobs]

    def _config_revision(self):
        revision = self.store.get("config_revision")
        if not isinstance(revision, str) or not revision:
            revision = secrets.token_hex(8)
            self.store.put("config_revision", revision)
        return revision

    def _quota_rule_version(self):
        version = self.store.get("quota_rule_version")
        if not isinstance(version, str) or not version:
            version = secrets.token_hex(8)
            self.store.put("quota_rule_version", version)
        return version

    def _target_epoch(self):
        epoch = self.store.get("target_epoch")
        if not isinstance(epoch, str) or not epoch:
            epoch = secrets.token_hex(8)
            self.store.put("target_epoch", epoch)
        return epoch

    def _prepare_config_save(self, patch, site_mode, target_site_mode, expected,
                             explicit_identity, raw_explicit_identity,
                             explicit_target_identity, raw_explicit_target_identity):
        previous = self.store.get("config")
        old_base = _normalized_saved_base(previous["upstream_base"], "UPSTREAM_BASE_URL")
        old_target = _normalized_saved_base(previous.get("target_base"), "TARGET_BASE_URL")
        if expected is not None:
            current_expected = {
                "upstream_base": old_base,
                "upstream_email": previous.get("upstream_email", ""),
                "target_base": old_target,
                "revision": self._config_revision(),
            }
            for key, value in expected.items():
                actual = current_expected[key]
                compare = _normalized_saved_base(value, key.upper()) if key.endswith("_base") else value
                if compare != actual:
                    raise SyncError("配置已被其他页面修改，请刷新后重试")
        values = self.merge_config(patch, validate_config=False)
        old_alias = _normalized_saved_base(previous.get("upstream_identity_base", ""), "UPSTREAM_IDENTITY_BASE_URL")
        old_identity = old_alias or old_base
        new_base = values["upstream_base"]
        old_target_alias = _normalized_saved_base(previous.get("target_identity_base", ""), "TARGET_IDENTITY_BASE_URL")
        old_target_identity = old_target_alias or old_target
        new_target = values["target_base"]
        email_changed = previous.get("upstream_email") != values["upstream_email"]
        target_base_changed = old_target != new_target
        base_changed = old_base != new_base

        # Resolve target identity first so same-site target URL changes (e.g. domain <-> LAN IP)
        # preserve target_id, state.json, users, quota rules, and upstream Key reuse.
        explicit_t_identity = (_normalized_saved_base(raw_explicit_target_identity, "TARGET_IDENTITY_BASE_URL")
                               if raw_explicit_target_identity else "")
        target_identity_explicitly_changed = explicit_target_identity and (
            values["target_identity_base"] != old_target_alias
            or (bool(explicit_t_identity) and explicit_t_identity == new_target and old_target_identity != new_target))
        old_target_key_prefix = previous.get("target_key_prefix", "")
        key_prefix_explicitly_changed = "target_key_prefix" in patch and values["target_key_prefix"] != old_target_key_prefix
        if target_site_mode == "new_site":
            if target_identity_explicitly_changed and values["target_identity_base"]:
                raise SyncError("切换到全新本地站点时不能同时指定原本地站点地址")
            if key_prefix_explicitly_changed and values["target_key_prefix"]:
                raise SyncError("切换到全新本地站点时不能同时指定原本地 Key 前缀")
            if old_target_alias and new_target == old_target_identity:
                raise SyncError("切换到全新本地站点时，新地址不能与当前沿用的原本地站点身份相同")
            values["target_identity_base"] = ""
            values["target_key_prefix"] = ""
        elif target_site_mode == "same_site":
            if explicit_target_identity and raw_explicit_target_identity == "" and old_target_alias:
                raise SyncError("同时清空了原本地站点地址，如要切换到全新本地站点请选择「切换到全新的本地 Sub2API」")
            if target_identity_explicitly_changed and explicit_t_identity not in {"", old_target_identity}:
                raise SyncError("同时修改了原本地站点地址，请清空原本地站点地址或取消自动沿用后再保存")
            values["target_identity_base"] = "" if old_target_identity == new_target else old_target_identity
        elif not target_identity_explicitly_changed and target_base_changed:
            values["target_identity_base"] = (
                old_target_identity
                if old_target_identity != new_target and self._has_target_history(previous) else "")
        if target_identity_explicitly_changed and not key_prefix_explicitly_changed:
            values["target_key_prefix"] = ""
        new_target_identity = values["target_identity_base"] or new_target
        target_identity_changed = old_target_identity != new_target_identity

        explicit_u_identity = (_normalized_saved_base(raw_explicit_identity, "UPSTREAM_IDENTITY_BASE_URL")
                               if raw_explicit_identity else "")
        identity_explicitly_changed = explicit_identity and (
            values["upstream_identity_base"] != old_alias
            or (bool(explicit_u_identity) and explicit_u_identity == new_base and old_identity != new_base))
        if site_mode == "new_site":
            if identity_explicitly_changed and values["upstream_identity_base"]:
                raise SyncError("切换到全新上游站点时不能同时指定原站点地址")
            values["upstream_identity_base"] = ""
        elif site_mode == "same_site":
            if email_changed or target_identity_changed or target_site_mode == "new_site":
                raise SyncError("更改上游邮箱或本地站点时无法沿用原上游站点身份")
            if identity_explicitly_changed and explicit_u_identity not in {"", old_identity}:
                raise SyncError("同时修改了原站点地址，请清空原站点地址或取消自动沿用后再保存")
            values["upstream_identity_base"] = "" if old_identity == new_base else old_identity
        elif not identity_explicitly_changed:
            if email_changed or target_identity_changed or target_site_mode == "new_site":
                values["upstream_identity_base"] = ""
            elif base_changed:
                values["upstream_identity_base"] = (
                    old_identity if old_identity != new_base and self._has_upstream_history(previous) else "")
        config = self.config(values)
        values["upstream_identity_base"] = config.upstream_identity_base
        values["target_identity_base"] = config.target_identity_base
        values["target_key_prefix"] = config.target_key_prefix

        old_effective = (old_identity, previous.get("upstream_email"), old_target_identity)
        new_effective = (values["upstream_identity_base"] or new_base, values["upstream_email"],
                         values["target_identity_base"] or new_target)
        identity_changed = old_effective != new_effective
        same_site_domain_changed = base_changed and not identity_changed
        same_site_target_changed = target_base_changed and not target_identity_changed and target_site_mode != "new_site"
        recovered_identity = (identity_changed and not target_identity_changed and not email_changed
                              and bool(values["upstream_identity_base"]))
        recovered_target_identity = (target_identity_changed and not target_base_changed and not email_changed
                                     and bool(values["target_identity_base"]) and target_site_mode != "new_site")
        recovered_key_prefix = (bool(values["target_key_prefix"]) and values["target_key_prefix"] != old_target_key_prefix
                                and target_site_mode != "new_site")
        target_site_switched = (target_identity_changed and not recovered_target_identity) or target_site_mode == "new_site"
        old_rules, new_rules = self._rules(previous), self._rules(values)
        session_sides = [side for side in ("upstream", "target") if any(
            previous.get(f"{side}_{token}") != values[f"{side}_{token}"]
            for token in ("access_token", "refresh_token"))]
        if target_site_mode == "new_site" and "target" not in session_sides:
            session_sides.append("target")
        if site_mode == "new_site" and "upstream" not in session_sides:
            session_sides.append("upstream")
        requires_idle = (
            target_site_switched or identity_changed or recovered_key_prefix
            or any(self._busy_view(values, key) != self._busy_view(previous, key)
                   for key in values if key not in LIVE_SETTINGS))
        return {
            "previous": previous, "values": values, "config": config,
            "old_base": old_base, "old_identity": old_identity, "new_base": new_base,
            "old_target": old_target, "old_target_identity": old_target_identity, "new_target": new_target,
            "target_changed": target_site_switched, "identity_changed": identity_changed,
            "same_site_domain_changed": same_site_domain_changed,
            "same_site_target_changed": same_site_target_changed,
            "recovered_identity": recovered_identity,
            "recovered_target_identity": recovered_target_identity,
            "recovered_key_prefix": recovered_key_prefix,
            "old_rules": old_rules, "new_rules": new_rules,
            "session_sides": session_sides, "requires_idle": requires_idle,
        }

    def _commit_config_save(self, prepared):
        previous = prepared["previous"]
        values = prepared["values"]
        config = prepared["config"]
        old_base = prepared["old_base"]
        old_identity = prepared["old_identity"]
        new_base = prepared["new_base"]
        old_target = prepared["old_target"]
        old_target_identity = prepared["old_target_identity"]
        new_target = prepared["new_target"]
        target_changed = prepared["target_changed"]
        identity_changed = prepared["identity_changed"]
        same_site_domain_changed = prepared["same_site_domain_changed"]
        same_site_target_changed = prepared["same_site_target_changed"]
        recovered_identity = prepared["recovered_identity"]
        recovered_target_identity = prepared["recovered_target_identity"]
        recovered_key_prefix = prepared["recovered_key_prefix"]
        old_rules = prepared["old_rules"]
        new_rules = prepared["new_rules"]
        session_sides = prepared["session_sides"]
        invalidate_sessions = session_sides and config.state_file.exists()
        with state_lock(config.state_file) if invalidate_sessions else nullcontext():
            self.store.put("config", values)
            if invalidate_sessions:
                try:
                    state = State(config)
                    sessions = state.data["sessions"]
                    if any(side in sessions for side in session_sides):
                        for side in session_sides:
                            sessions.pop(side, None)
                        state.save()
                except (OSError, SyncError):
                    self.log("WARNING", "配置已保存，但清理缓存会话失败；下次同步将校验新凭据")
        # Removing a rule only stops management. The state file retains its IDs and Keys.
        for key in old_rules.keys() - new_rules.keys():
            self.store.put(key, None)
            self.store.put(key + "_schedule", None)
        if identity_changed:
            self.store.put("report", {})
            self.store.put("groups", [])
            for key in {*old_rules, *new_rules}:
                self.store.put(key, {})
                self.store.put(key + "_schedule", {})
        if target_changed:
            self.store.put("users", [])
            rule = self.store.get("quota_rule")
            rule.update(enabled=False, user_ids=[], next_run_at=None)
            self.store.put("quota_rule", rule)
            self.store.put("quota_rule_version", secrets.token_hex(8))
            self.store.put("target_epoch", secrets.token_hex(8))
            self.store.put("quota_retry", None)
        for side in ("upstream", "target"):
            if any(previous.get(key) != values[key] for key in values
                   if key.startswith(side + "_") and key not in {f"{side}_identity_base", "target_key_prefix"}):
                self.store.put("connection_" + side, None)
        if values["sync_enabled"] and (same_site_domain_changed or recovered_identity
                                       or recovered_target_identity or recovered_key_prefix):
            self.store.put("sync_schedule", {"next_run": time.time()})
        elif previous["interval_minutes"] != values["interval_minutes"] or (
                not previous["sync_enabled"] and values["sync_enabled"]):
            self.store.put("sync_schedule", {"next_run": time.time() + values["interval_minutes"] * 60})
        # Re-check immediately when a configured rule or its prerequisites change.
        prerequisites = previous.get("sync_accounts") != values["sync_accounts"]
        for key, rule in new_rules.items():
            if (same_site_domain_changed or recovered_target_identity or recovered_key_prefix
                    or prerequisites or old_rules.get(key) != rule):
                self._schedule_stable_now(key, rule, time.time())
        self.store.put("config_revision", secrets.token_hex(8))
        if same_site_domain_changed and same_site_target_changed:
            self.log("INFO", f"已更换上游地址（{old_base} → {new_base}）与本地地址（{old_target} → {new_target}），原站点身份与历史 Key 已保持")
        elif same_site_domain_changed:
            self.log("INFO", f"已更换同一上游站点的地址：{old_base} → {new_base}，沿用站点身份 {old_identity}")
        elif same_site_target_changed:
            self.log("INFO", f"已更换同一本地站点的访问地址：{old_target} → {new_target}，沿用本地站点身份 {old_target_identity}")
        elif recovered_identity:
            self.log("INFO", f"已恢复原上游站点身份：{values['upstream_identity_base']}")
        elif recovered_target_identity:
            self.log("INFO", f"已恢复原本地站点身份：{values['target_identity_base']}")
        elif recovered_key_prefix:
            self.log("INFO", f"已沿用上游历史 Key 前缀：{values['target_key_prefix']}")
        else:
            self.log("INFO", "连接与同步设置已保存")

    def save_config(self, patch):
        patch = dict(patch)
        stop_running_jobs = patch.pop("stop_running_jobs", False)
        if type(stop_running_jobs) is not bool:
            raise SyncError("停止任务参数无效")
        site_mode = patch.pop("upstream_site_mode", None)
        if site_mode not in (None, "same_site", "new_site"):
            raise SyncError("上游站点切换方式无效")
        target_site_mode = patch.pop("target_site_mode", None)
        if target_site_mode not in (None, "same_site", "new_site"):
            raise SyncError("本地站点切换方式无效")
        expected = patch.pop("expected_config", None)
        if expected is not None:
            if (not isinstance(expected, dict) or not expected
                    or set(expected) - {"upstream_base", "upstream_email", "target_base", "revision"}
                    or any(not isinstance(value, str) for value in expected.values())):
                raise SyncError("配置校验基线无效")
        explicit_identity = "upstream_identity_base" in patch
        raw_explicit_identity = (patch["upstream_identity_base"].strip()
                                 if explicit_identity and isinstance(patch.get("upstream_identity_base"), str) else "")
        explicit_target_identity = "target_identity_base" in patch
        raw_explicit_target_identity = (
            patch["target_identity_base"].strip()
            if explicit_target_identity and isinstance(patch.get("target_identity_base"), str) else "")
        need_drain = False
        with self.settings_lock:
            prepared = self._prepare_config_save(
                patch, site_mode, target_site_mode, expected,
                explicit_identity, raw_explicit_identity,
                explicit_target_identity, raw_explicit_target_identity)
            with self.pending_lock:
                if self.closing:
                    raise SyncError("工作台服务正在关闭")
                if self.draining:
                    if not stop_running_jobs:
                        raise SyncError("正在停止任务并保存配置，请稍后重试")
                    need_drain = True
                elif self.busy and prepared["requires_idle"]:
                    if not stop_running_jobs:
                        raise JobsBusyError("任务执行中，请在完成后修改连接与同步参数",
                                            active_jobs=self._active_jobs_locked())
                    need_drain = True
            if not need_drain:
                self._commit_config_save(prepared)
                return self.public_config()

        # Revalidate under save_drain_lock -> settings_lock -> pending_lock BEFORE cancelling any jobs (prevents stale saves
        # from interrupting newer jobs), then release settings_lock while waiting so workers acquiring settings_lock never deadlock.
        with self.save_drain_lock:
            drain_timeout = 40
            tokens = []
            with self.settings_lock:
                prepared = self._prepare_config_save(
                    patch, site_mode, target_site_mode, expected,
                    explicit_identity, raw_explicit_identity,
                    explicit_target_identity, raw_explicit_target_identity)
                raw_timeout = prepared["previous"].get("timeout", 30)
                if type(raw_timeout) is int and 1 <= raw_timeout <= 120:
                    drain_timeout = max(35, raw_timeout + 10)
                with self.pending_lock:
                    if self.closing:
                        raise SyncError("工作台服务正在关闭")
                    if not self.busy or not prepared["requires_idle"]:
                        self._commit_config_save(prepared)
                        return self.public_config()
                    self.draining = True
                    for job_id in list(self.busy):
                        self.cancelled_jobs.add(job_id)
                        token = self.job_cancels.get(job_id)
                        if token is not None:
                            tokens.append(token)
            try:
                for token in tokens:
                    token.cancel("已停止任务以便保存配置")
                with self.pending_lock:
                    self.idle_condition.wait_for(lambda: not self.busy or self.closing, timeout=drain_timeout)
                    if self.closing:
                        raise SyncError("工作台服务正在关闭")
                    if self.busy:
                        raise SyncError("仍有任务正在收尾，暂未能停止；请稍后重试")
                with self.settings_lock:
                    prepared = self._prepare_config_save(
                        patch, site_mode, target_site_mode, expected,
                        explicit_identity, raw_explicit_identity,
                        explicit_target_identity, raw_explicit_target_identity)
                    self._commit_config_save(prepared)
                    return self.public_config()
            finally:
                with self.pending_lock:
                    if not self.closing:
                        self.draining = False
                    self.cancelled_jobs.intersection_update(self.busy)

    @staticmethod
    def _busy_view(values, key):
        """Setting value compared while work runs; rule intervals may change at any time."""
        return without_live_fields(values[key]) if key == "stable_groups" else values.get(key)

    def _rules(self, values=None):
        values = values or getattr(self.context, "settings", None) or self.store.get("config")
        return {rule_key(rule): rule for rule in stable_rules(values)}

    def _schedule_stable_now(self, key, rule, now):
        self.store.put(key + "_schedule", {entry: now for _, entry, _ in CADENCE[rule["strategy"]]})

    @staticmethod
    def _read_profile_state(path: Path) -> dict:
        try:
            state = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError, RecursionError):
            return {}
        return state if isinstance(state, dict) else {}

    @staticmethod
    def _state_route_mappings(state: dict):
        groups = state.get("groups")
        ordinary = (entry for entry in groups.values() if isinstance(entry, dict)) if isinstance(groups, dict) else ()
        stable = (entry for key, entry in state.items()
                  if key.startswith(("low_cost", "best_source")) and isinstance(entry, dict))
        return ordinary, stable

    @staticmethod
    def _profile_route_counts(state: dict) -> tuple[int, int]:
        ordinary, stable = Service._state_route_mappings(state)
        return (sum(bool(entry.get("local_group_id") or entry.get("local_account_id")) for entry in ordinary),
                sum(bool(entry.get("local_group_id") or entry.get("local_account_id")) for entry in stable))

    @staticmethod
    def _state_route_counts(path: Path) -> tuple[int, int]:
        return Service._profile_route_counts(Service._read_profile_state(path))

    @staticmethod
    def _state_has_routes(path: Path) -> bool:
        ordinary, stable = Service._state_route_mappings(Service._read_profile_state(path))
        return (any(entry.get("local_group_id") or entry.get("local_account_id") or entry.get("upstream_key_id")
                    for entry in ordinary)
                or any(entry.get("local_group_id") or entry.get("local_account_id") or entry.get("upstream_id")
                       for entry in stable))

    def _has_matching_group_exists_failure(self, values: dict) -> bool:
        try:
            current_base, _ = normalize_base(values.get("upstream_base", ""), "UPSTREAM_BASE_URL")
            current_target, _ = normalize_base(values.get("target_base", ""), "TARGET_BASE_URL")
        except SyncError:
            return False
        current_email = values.get("upstream_email", "")
        if not isinstance(current_email, str):
            return False
        for job in self.store.jobs(20):
            if (job.get("kind") not in {"sync", "low_cost", "best_source"}
                    or job.get("status") != "failed"
                    or "GROUP_EXISTS" not in (job.get("error") or "")):
                continue
            payload = self.store.job_payload(job["id"]) or {}
            settings = payload.get("_settings")
            if not isinstance(settings, dict):
                return True  # Legacy job without embedded settings
            if (_normalized_saved_base(settings.get("upstream_base"), "UPSTREAM_BASE_URL") == current_base
                    and settings.get("upstream_email", "") == current_email
                    and _normalized_saved_base(settings.get("target_base"), "TARGET_BASE_URL") == current_target):
                return True
        return False

    @staticmethod
    def _profile_key_count(state: dict) -> int:
        ordinary, stable = Service._state_route_mappings(state)
        keys = {entry["upstream_key_id"] for entry in ordinary if type(entry.get("upstream_key_id")) is int}
        for entry in stable:
            keys.update(key_id for key_id in (entry.get("keys") or {}).values() if type(key_id) is int)
        return len(keys)

    @staticmethod
    def _profile_target_overlap(current_state: dict, candidate_state: dict) -> tuple[int, bool]:
        """Count matching local route IDs and reject candidates with conflicting group or account IDs."""
        matched = 0
        cur_groups = current_state.get("groups")
        cand_groups = candidate_state.get("groups")
        if isinstance(cur_groups, dict) and isinstance(cand_groups, dict):
            for gid in set(cur_groups) & set(cand_groups):
                cur, cand = cur_groups.get(gid), cand_groups.get(gid)
                if not isinstance(cur, dict) or not isinstance(cand, dict):
                    continue
                cur_lgid, cand_lgid = cur.get("local_group_id"), cand.get("local_group_id")
                cur_laid, cand_laid = cur.get("local_account_id"), cand.get("local_account_id")
                if type(cur_lgid) is int and type(cand_lgid) is int and cur_lgid != cand_lgid:
                    return 0, True
                if type(cur_laid) is int and type(cand_laid) is int and cur_laid != cand_laid:
                    return 0, True
                if type(cur_lgid) is int and cur_lgid == cand_lgid:
                    matched += 1
        for key in set(current_state) & set(candidate_state):
            if not key.startswith(("low_cost", "best_source")):
                continue
            cur, cand = current_state.get(key), candidate_state.get(key)
            if not isinstance(cur, dict) or not isinstance(cand, dict):
                continue
            cur_lgid, cand_lgid = cur.get("local_group_id"), cand.get("local_group_id")
            cur_laid, cand_laid = cur.get("local_account_id"), cand.get("local_account_id")
            if type(cur_lgid) is int and type(cand_lgid) is int and cur_lgid != cand_lgid:
                return 0, True
            if type(cur_laid) is int and type(cand_laid) is int and cur_laid != cand_laid:
                return 0, True
            if type(cur_lgid) is int and cur_lgid == cand_lgid:
                matched += 1
        return matched, False

    def _has_upstream_history(self, values: dict) -> bool:
        try:
            config = self.config(values)
        except SyncError:
            return False
        return (bool(config.upstream_identity_base) or self._state_has_routes(config.state_file)
                or bool(self.store.get("groups"))
                or any((self.store.get(key) or {}).get("local_group_id") for key in self._rules(values)))

    def _has_target_history(self, values: dict) -> bool:
        try:
            config = self.config(values)
        except SyncError:
            return False
        quota = self.store.get("quota_rule") or {}
        return (bool(config.target_identity_base) or self._state_has_routes(config.state_file)
                or bool(self.store.get("groups")) or bool(self.store.get("users"))
                or bool(quota.get("enabled"))
                or any((self.store.get(key) or {}).get("local_group_id") for key in self._rules(values)))

    def upstream_identity_info(self, values=None) -> dict:
        try:
            config = self.config(values)
        except SyncError:
            return {"current": "", "migrated": False, "source_id": "", "has_routes": False, "candidates": []}
        occupied_endpoints = {canonical_endpoint(config.upstream_identity_api),
                              canonical_endpoint(config.target_api),
                              canonical_endpoint(config.target_identity_api)}
        try:
            current_path = config.state_file.resolve()
            paths = list((self.directory / "profiles").glob("*/state.json"))
        except (OSError, RuntimeError):
            paths = ()
        candidates = []
        for path in paths:
            try:
                if path.resolve() == current_path:
                    continue
                state = self._read_profile_state(path)
                identity = state.get("identity")
                if (type(state.get("version")) is not int or state["version"] != 1 or not isinstance(identity, dict)
                        or identity.get("upstream_email") != config.upstream_email
                        or identity.get("target_api") != config.target_identity_api):
                    continue
                upstream_api = identity.get("upstream_api")
                if not isinstance(upstream_api, str):
                    continue
                identity_base, identity_api = normalize_base(upstream_api, "UPSTREAM_IDENTITY_BASE_URL")
                if canonical_endpoint(identity_api) in occupied_endpoints:
                    continue
                groups, stable_groups = self._profile_route_counts(state)
                if not groups and not stable_groups:
                    continue
                updated_at = datetime.fromtimestamp(path.stat().st_mtime, timezone.utc).isoformat()
            except (OSError, ValueError, OverflowError, RuntimeError, SyncError):
                continue
            candidates.append({"identity_base": identity_base,
                               "source_id": hashlib.sha256((identity_api + "|" + config.upstream_email).encode()).hexdigest()[:12],
                               "groups": groups, "stable_groups": stable_groups, "updated_at": updated_at})
        return {"current": config.effective_upstream_identity_base, "migrated": bool(config.upstream_identity_base),
                "source_id": hashlib.sha256((config.upstream_identity_api + "|" + config.upstream_email).encode()).hexdigest()[:12],
                "has_routes": self._state_has_routes(config.state_file),
                "candidates": sorted(candidates, key=lambda row: row["updated_at"], reverse=True)}

    def target_identity_info(self, values=None) -> dict:
        try:
            config = self.config(values)
        except SyncError:
            return {"current": "", "migrated": False, "target_id": "", "has_routes": False,
                    "has_keys": False, "candidates": []}
        occupied_endpoints = {canonical_endpoint(config.target_identity_api),
                              canonical_endpoint(config.upstream_api),
                              canonical_endpoint(config.upstream_identity_api)}
        current_state = self._read_profile_state(config.state_file)
        try:
            current_path = config.state_file.resolve()
            paths = list((self.directory / "profiles").glob("*/state.json"))
        except (OSError, RuntimeError):
            paths = ()
        candidates = []
        for path in paths:
            try:
                if path.resolve() == current_path:
                    continue
                state = self._read_profile_state(path)
                identity = state.get("identity")
                if (type(state.get("version")) is not int or state["version"] != 1 or not isinstance(identity, dict)
                        or identity.get("upstream_email") != config.upstream_email):
                    continue
                cand_upstream_api = identity.get("upstream_api")
                target_api = identity.get("target_api")
                if not isinstance(cand_upstream_api, str) or not isinstance(target_api, str):
                    continue
                same_upstream = cand_upstream_api == config.upstream_identity_api
                if not same_upstream and config.upstream_identity_base:
                    continue
                cand_upstream_base, cand_upstream_norm_api = normalize_base(cand_upstream_api, "UPSTREAM_IDENTITY_BASE_URL")
                identity_base, identity_api = normalize_base(target_api, "TARGET_IDENTITY_BASE_URL")
                if canonical_endpoint(identity_api) in occupied_endpoints:
                    continue
                if not same_upstream and canonical_endpoint(cand_upstream_norm_api) in {
                        canonical_endpoint(config.target_api), canonical_endpoint(identity_api)}:
                    continue
                groups, stable_groups = self._profile_route_counts(state)
                keys = self._profile_key_count(state)
                if not groups and not stable_groups and not keys:
                    continue
                matched_groups, _ = self._profile_target_overlap(current_state, state) if same_upstream else (0, False)
                updated_at = datetime.fromtimestamp(path.stat().st_mtime, timezone.utc).isoformat()
            except (OSError, ValueError, OverflowError, RuntimeError, SyncError):
                continue
            entry = {
                "identity_base": identity_base,
                "target_id": hashlib.sha256(identity_api.encode()).hexdigest()[:12],
                "groups": groups, "stable_groups": stable_groups, "keys": keys,
                "matched_groups": matched_groups, "updated_at": updated_at,
            }
            if not same_upstream:
                entry["upstream_identity_base"] = cand_upstream_base
            candidates.append(entry)
        candidates.sort(
            key=lambda row: (not row.get("upstream_identity_base"), row["matched_groups"] > 0,
                             row["matched_groups"], row["keys"], row["updated_at"]),
            reverse=True,
        )
        report = self.store.get("report") or {}
        foreign_key_prefixes = [
            row for row in (report.get("foreign_key_prefixes") or [])
            if isinstance(row, dict) and row.get("target_id") and row.get("target_id") != config.effective_target_id
        ]
        return {
            "current": config.effective_target_identity_base,
            "migrated": bool(config.target_identity_base or config.target_key_prefix),
            "target_id": config.effective_target_id,
            "key_prefix": config.target_key_prefix,
            "has_routes": self._state_has_routes(config.state_file),
            "has_keys": self._profile_key_count(current_state) > 0,
            "candidates": candidates,
            "foreign_key_prefixes": foreign_key_prefixes,
        }

    def redact(self, message):
        values = self.store.get("config", {})
        message = str(message)
        for secret in [values.get(key) for key in SECRETS] + getattr(self.context, "secrets", []):
            if secret:
                message = message.replace(secret, "••••••")
        message = re.sub(r"\b(?:adm_sc_|sk-)[A-Za-z0-9_-]{8,}", "••••••", message)
        message = re.sub(r"；报告：[\s\S]*$", "", message)
        return message[:3000]

    def log(self, level, message, job_id=None):
        self.store.log(level, self.redact(message), job_id or getattr(self.context, "job_id", None))

    def track(self, job_id, **fields):
        # Replace rather than mutate: request threads read entries without a lock.
        self.live[job_id] = {**self.live.get(job_id, {}), **fields, "updated": time.time()}

    def progress(self, step, done=None, total=None):
        """The running job's current step; a new step clears the previous step's request."""
        job_id = getattr(self.context, "job_id", None)
        if job_id:
            self.track(job_id, step=self.redact(step), done=done, total=total, request=None)

    def jobs(self, limit=30, before=None):
        return [self._with_progress(job) for job in self.store.jobs(limit, before)]

    def job(self, job_id):
        return self._with_progress(self.store.job(job_id))

    def _with_progress(self, job):
        live = self.live.get(job["id"]) if job and job["status"] == "running" else None
        if live:
            request = live.get("request")
            job["progress"] = {"step": live.get("step"), "done": live.get("done"), "total": live.get("total"),
                               "request": self.redact(request) if request else None,
                               "request_seconds": int(time.time() - live["request_at"]) if request else None}
        return job

    @staticmethod
    def _effective_target_identity(values: dict) -> str:
        alias = _normalized_saved_base(values.get("target_identity_base", ""), "TARGET_IDENTITY_BASE_URL")
        return alias or _normalized_saved_base(values.get("target_base", ""), "TARGET_BASE_URL")

    def submit(self, kind, payload=None, request_key=None):
        if kind not in {"sync", "preview", "connect", "refresh_users", "batch_users", "quota_reset", *SELECTORS}:
            raise SyncError("未知任务类型")
        payload = copy.deepcopy(payload or {})
        with self.settings_lock, self.pending_lock:
            if self.closing:
                raise SyncError("工作台服务正在关闭")
            if self.draining:
                raise SyncError("正在停止任务并保存配置，请稍后重试")
            payload["_settings"] = self.store.get("config")
            if kind == "quota_reset" and payload.get("period"):
                payload.setdefault("rule_version", self._quota_rule_version())
                payload.setdefault("target_base", self._effective_target_identity(payload["_settings"]))
            singleton = kind in {"sync", "preview", "refresh_users", "quota_reset", *SELECTORS}
            slot = self._slot(kind, payload)
            if singleton and slot in self.pending_kinds:
                raise SyncError("同类任务正在执行，请等待完成")
            job_id, created = self.store.create_job(kind, payload, request_key)
            if not created:
                return job_id
            if singleton:
                self.pending_kinds.add(slot)
            self.busy.add(job_id)
            self.job_cancels[job_id] = CancellationToken()
            self.active_meta[job_id] = {
                "id": job_id, "kind": kind,
                "platform": payload.get("platform") if kind in SELECTORS else None,
                "created": time.time(),
            }
            self.pool.submit(self._run_job, job_id, kind, payload)
        return job_id

    def submit_quota_reset(self, rule_patch, request_key=None, expected_target_base=None, expected_target_epoch=None):
        if expected_target_base is not None and not isinstance(expected_target_base, str):
            raise SyncError("目标站点校验参数无效")
        if expected_target_epoch is not None and not isinstance(expected_target_epoch, str):
            raise SyncError("目标站点校验参数无效")
        with self.settings_lock:
            if expected_target_base is not None:
                current_target = _normalized_saved_base(self.store.get("config").get("target_base"), "TARGET_BASE_URL")
                if _normalized_saved_base(expected_target_base, "TARGET_BASE_URL") != current_target:
                    raise SyncError("本地站点已变更，请刷新成员列表后重新确认重置")
            if expected_target_epoch is not None and expected_target_epoch != self._target_epoch():
                raise SyncError("本地站点已变更，请刷新成员列表后重新确认重置")
            rule = self._quota_rule(rule_patch, persist=False)
            if rule["scope"] == "selected" and not rule["user_ids"]:
                raise SyncError("请至少选择一位成员")
            return self.submit("quota_reset", {"rule": rule}, "manual-reset:" + request_key if request_key else None)

    @staticmethod
    def _slot(kind, payload):
        """One queued check per preferred group; jobs queued before rules existed checked the OpenAI groups."""
        return f"{kind}:{payload.get('platform', 'openai')}" if kind in SELECTORS else kind

    def _finalize_job_locked(self, job_id, kind, payload, status, result=None, error=None):
        self.pending_kinds.discard(self._slot(kind, payload))
        self.busy.discard(job_id)
        self.job_cancels.pop(job_id, None)
        self.cancelled_jobs.discard(job_id)
        self.active_meta.pop(job_id, None)
        try:
            self.store.set_job(job_id, status, result=result, error=error)
        except Exception as exc:
            logging.getLogger("flow").error("Job %s status persistence failed: %s", job_id, type(exc).__name__)
        finally:
            if not self.busy:
                self.idle_condition.notify_all()

    def _run_job(self, job_id, kind, payload):
        with self.pending_lock:
            token = self.job_cancels.get(job_id)
            early_cancelled = job_id in self.cancelled_jobs or (token is not None and token.is_cancelled())
        if early_cancelled:
            reason = "已停止任务以便保存配置"
            try:
                reason = self.redact(token.reason if token else reason)
                self.log("INFO", "排队中的任务已取消（因保存配置停止）", job_id)
                if kind == "quota_reset" and payload.get("period"):
                    self._monthly_retry(payload, True)
            except Exception as exc:
                logging.getLogger("flow").error("Cancelled job %s pre-start cleanup failed: %s", job_id, type(exc).__name__)
            finally:
                with self.pending_lock:
                    self._finalize_job_locked(job_id, kind, payload, "interrupted", error=reason)
            return
        self.context.job_id = job_id
        self.context.settings = payload.get("_settings", self.store.get("config"))
        self.context.secrets = [row.get("password") for row in payload.get("users", [])]
        self.context.secrets += [value for key, value in payload.get("settings", {}).items() if key in SECRETS]
        self.track(job_id, step=None)
        self.store.set_job(job_id, "running")
        self.log("INFO", f"开始检测{rule_label({'strategy': kind, 'platform': payload.get('platform', 'openai')})} 分组"
                 if kind in SELECTORS else
                 {"sync": "开始同步可用分组", "preview": "开始同步预览", "connect": "开始连接测试",
                  "refresh_users": "正在读取成员列表", "batch_users": "开始批量创建成员",
                  "quota_reset": "开始重置成员余额"}[kind])
        status, result, job_error = "failed", None, None
        set_cancel_token(token)
        try:
            check_cancelled()
            if kind == "connect":
                result = self._test_connection(payload)
            elif kind in {"sync", "preview"}:
                result = self._sync(kind == "preview")
            elif kind in SELECTORS:
                result = self._check_stable(f"{kind}:{payload.get('platform', 'openai')}", payload.get("mode", "ranking"),
                                            upstream_id=payload.get("upstream_id"))
            elif kind == "refresh_users":
                result = self._refresh_users()
            elif kind == "batch_users":
                result = self._batch_users(job_id, payload)
            else:
                result = self._reset_balances(job_id, payload)
            status = "partial" if result.get("failed", 0) or result.get("errors") else "success"
            if kind == "quota_reset" and payload.get("period"):
                self._monthly_retry(payload, bool(result.get("retryable")))
            self.log("INFO", "任务完成" if status == "success" else "任务部分完成，请查看明细")
        except JobCancelled as error:
            status, job_error = "interrupted", self.redact(error)
            self.log("INFO", f"任务已停止：{job_error}")
            if kind == "quota_reset" and payload.get("period"):
                self._monthly_retry(payload, True)
        except SyncError as error:
            status, job_error = "failed", self.redact(error)
            if kind == "connect" and not payload.get("settings"):
                self.store.put("connection_" + payload.get("side", "unknown"), {
                    "ok": False, "tested_at": time.time(), "message": self.redact(error)})
            self.log("ERROR", str(error))
            if kind == "quota_reset" and payload.get("period"):
                self._monthly_retry(payload, True)
        except Exception as error:
            diagnostic = f"执行中断（{type(error).__name__}），请查看配置并重试"
            status, job_error = "failed", diagnostic
            self.log("ERROR", diagnostic)
            logging.getLogger("flow").error("Job %s failed: %s", job_id, type(error).__name__)
        finally:
            set_cancel_token(None)
            self.live.pop(job_id, None)
            self.context.job_id = None
            self.context.settings = None
            self.context.secrets = []
            with self.pending_lock:
                self._finalize_job_locked(job_id, kind, payload, status, result=result, error=job_error)

    def _test_connection(self, payload):
        side = payload.get("side")
        if side not in ("upstream", "target"):
            raise SyncError("请选择上游或本地连接")
        values = self.merge_config(payload.get("settings", {}))
        config = self.config(values)
        client = Client(config, MemoryState(), side)
        mode = values[side + "_auth_mode"]
        if mode == "login":
            client.access_token, client.refresh_token = "", ""
        started = time.monotonic()
        saved = self.store.get("config")
        matching = all(values[key] == saved[key] for key in values if key.startswith(side + "_"))
        try:
            if side == "upstream":
                groups = client.request("GET", "/groups/available")
                result = {"groups": len(groups), "message": f"连接成功，可读取 {len(groups)} 个分组"}
            else:
                data = client.request("GET", "/admin/groups?page=1&page_size=1")
                result = {"groups": data.get("total", 0), "message": "连接成功，管理员认证有效"}
        except SyncError as error:
            if matching:
                self.store.put("connection_" + side, {"ok": False, "tested_at": time.time(), "message": self.redact(error)})
            raise
        result.update({"side": side, "latency_ms": round((time.monotonic() - started) * 1000),
                       "tested_at": time.time(), "ok": True})
        # An unsaved draft must not overwrite a saved connection's status.
        if matching:
            self.store.put("connection_" + side, result)
        self.log("INFO", result["message"])
        return result

    def _sync(self, preview):
        values = getattr(self.context, "settings", None) or self.store.get("config")
        config = self.config(values)
        config.dry_run = preview
        with state_lock(config.state_file):
            state = State(config)
            engine = Synchronizer(config, state)
            rules = self._rules(values)
            retry_platforms = config.sync_platforms | {rule["platform"] for rule in rules.values()
                                                      if not preview and rule["enabled"] and config.sync_accounts}
            snapshot = engine.load_snapshot(retry_platforms=retry_platforms)
            if not preview and config.sync_accounts:
                sync_candidates, _ = select_usable(*snapshot, config, engine.upstream.server_time)
                engine.reserved_sync_groups = {row.source["id"] for row in sync_candidates}
            stable = {}
            stable_errors = []
            for key, rule in rules.items():
                check_cancelled()
                if preview or not rule["enabled"] or not config.sync_accounts:
                    continue
                label = rule_label(rule)
                schedule = self.store.get(key + "_schedule") or {}
                if schedule.get("conflict_until", 0) > time.time():
                    stable_errors.append({"error": f"优选分组「{label}」此前因本地同名分组冲突（409 GROUP_EXISTS）"
                                                   "已暂停重试，请沿用原站点身份或处理同名分组后手动检测"})
                    continue
                self.progress(f"检测优选分组「{label}」")
                fallback = CADENCE[rule["strategy"]][-1][0]  # the lightest check when nothing is due
                try:
                    stable[key] = self._reconcile_stable(
                        key, engine, values, snapshot, self._due_stable_mode(key) or fallback)
                except APIError as error:
                    if error.status != 409 or error.code != "GROUP_EXISTS":
                        raise
                    message = f"优选分组「{label}」：{error}"
                    LOG.error("%s", message)
                    stable_errors.append({"error": message})
            check_cancelled()
            report = engine.cycle(snapshot=snapshot)
            if stable_errors:
                report["errors"].extend(stable_errors)
                write_private_json(config.report_file, report)
        if not preview:
            self.store.put("report", report)
            self._cache_groups(config, report)
            self.store.put("sync_schedule", {"next_run": time.time() + self.store.get("config")["interval_minutes"] * 60})
        else:
            self.store.put("preview", report)
        return {"usable_groups": report["usable_groups"], "usable_models": report["usable_models"],
                "pending": report["pending"], "errors": report["errors"],
                "warnings": report.get("warnings", []), "preview": preview, "stable": stable,
                "new_keys": report.get("new_upstream_keys", 0),
                "reused_keys": report.get("reused_upstream_keys", 0),
                "deactivated_surplus": report.get("deactivated_surplus", 0),
                "concurrency_fixed": report.get("concurrency_fixed", 0),
                "endpoints_updated": report.get("endpoints_updated", 0),
                "pricing_updated": report.get("pricing_updated", 0),
                "billing_refreshed": report.get("billing_refreshed", 0),
                "models_added": report.get("models_added", 0)}

    def _due_stable_mode(self, key, now=None):
        """First due check in cadence order; "ranking" comes first because it covers availability too."""
        now = time.time() if now is None else now
        schedule = self.store.get(key + "_schedule") or {}
        if schedule.get("conflict_until", 0) > now:
            return None
        cadence = CADENCE[key.split(":", 1)[0]]
        return next((mode for mode, entry, _ in cadence if schedule.get(entry, 0) <= now), None)

    def _check_stable(self, key, mode, *, upstream_id=None):
        if mode not in {entry[0] for entry in CADENCE[key.split(":", 1)[0]]}:
            raise SyncError("检测模式无效")
        if upstream_id is not None:
            mode = "ranking"  # a manual choice always gets a complete candidate evaluation
        values = getattr(self.context, "settings", None) or self.store.get("config")
        config = self.config(values)
        with state_lock(config.state_file):
            engine = Synchronizer(config, State(config))
            snapshot = engine.load_snapshot(retry_platforms={key.split(":", 1)[1]})
            return self._reconcile_stable(key, engine, values, snapshot, mode, upstream_id=upstream_id)

    def _reconcile_stable(self, key, engine, values, snapshot, mode, *, upstream_id=None):
        rule = self._rules(values).get(key)
        if rule is None:
            raise SyncError("该优选分组已删除")
        selector = SELECTORS[rule["strategy"]](engine, rule)
        try:
            result = selector.reconcile(snapshot, mode=mode, upstream_id=upstream_id)
        except SyncError as error:
            # Keep the last route report and any IDs recovered during the failed check.
            previous = self.store.get(key) or {}
            previous.update({name: value for name, value in selector.mapping.items()
                             if name not in {"keys", "key_digest", "key_uncertain"}})
            self.store.put(key, previous)
            if isinstance(error, APIError) and error.status == 409 and error.code == "GROUP_EXISTS":
                self._backoff_stable(key, rule, GROUP_EXISTS_BACKOFF_MINUTES)
            raise
        self.store.put(key, result)
        with self.settings_lock:
            # Intervals can change while work is running; schedule from the latest saved values.
            latest = self._rules(self.store.get("config")).get(key, rule)
            schedule = self.store.get(key + "_schedule") or {}
            schedule.pop("conflict_until", None)
            now = time.time()
            for check, entry, interval in CADENCE[rule["strategy"]]:
                if mode == "ranking" or check == mode:
                    minutes = latest[interval]
                    if result.get("pending"):
                        minutes = min(minutes, latest["retry_minutes"])
                    schedule[entry] = now + minutes * 60
            self.store.put(key + "_schedule", schedule)
        return result

    def _backoff_stable(self, key, rule, min_minutes):
        """Back off deterministic 409 conflicts so the worker stays responsive for config fixes."""
        with self.settings_lock:
            latest = self._rules(self.store.get("config")).get(key)
            if latest is None:
                return
            schedule = self.store.get(key + "_schedule") or {}
            retry_at = time.time() + max(latest["retry_minutes"], min_minutes) * 60
            schedule["conflict_until"] = retry_at
            for _, entry, _ in CADENCE[rule["strategy"]]:
                schedule[entry] = max(schedule.get(entry, 0), retry_at)
            self.store.put(key + "_schedule", schedule)

    def _cache_groups(self, config, report):
        state = State(config)
        tagger = Synchronizer(config, state)
        previous = {group["upstream_id"]: group for group in self.store.get("groups", [])}
        rows = {}
        for group in report.get("groups", []):
            group_id = group["upstream_id"]
            mapping = state.data["groups"].get(str(group_id), {})
            reason = mapping.get("last_reason", "")
            rows[group_id] = {**group, "status": mapping.get("last_status", "pending"),
                              "local_group_id": mapping.get("local_group_id"),
                              "key_id": mapping.get("upstream_key_id"),
                              "reason": "" if reason == "healthy_models" else reason}
            if reason != "healthy_models" and mapping.get("local_group_id"):
                # A deferred update must not advertise planned models/rates as already installed.
                for target, source in (("name", "name"), ("models", "models"),
                                       ("local_rate", "last_rate"), ("source_rate", "source_rate")):
                    if mapping.get(source) is not None:
                        rows[group_id][target] = mapping[source]
        exclusions = {group["upstream_id"]: group for group in report.get("excluded", [])}
        for group_id, mapping in state.data["groups"].items():
            group_id = int(group_id)
            if group_id not in rows:
                old = previous.get(group_id, {})
                excluded = exclusions.get(group_id, {})
                rows[group_id] = {"upstream_id": group_id, "name": mapping.get("name") or old.get("name") or excluded.get("name") or f"分组 #{group_id}",
                                  "platform": mapping.get("platform") or old.get("platform") or excluded.get("platform", ""),
                                  "local_rate": mapping.get("last_rate"), "source_rate": mapping.get("source_rate"),
                                  "models": mapping.get("models", []), "status": mapping.get("last_status", "pending"),
                                  "local_group_id": mapping.get("local_group_id"), "key_id": mapping.get("upstream_key_id"),
                                  "reason": excluded.get("reason", mapping.get("last_reason", "")),
                                  "marker": tagger.marker(group_id)}
        for group_id, excluded in exclusions.items():
            if group_id not in rows:
                rows[group_id] = {**excluded, "status": "excluded", "models": [], "local_rate": None,
                                  "source_rate": None, "local_group_id": None, "key_id": None}
        self.store.put("groups", sorted(rows.values(), key=lambda group: (group.get("sync_order", 100000), group["upstream_id"])))

    def _target(self):
        config = self.config()
        return config, Client(config, State(config), "target")

    def _refresh_users(self):
        config, client = self._target()
        self.progress("读取成员列表")
        with state_lock(config.state_file):
            users = client.list_all("/admin/users")
        clean = [{key: user.get(key) for key in ("id", "email", "username", "role", "balance",
                                                 "concurrency", "status", "allowed_groups", "created_at")}
                 for user in users]
        self.store.put("users", clean)
        self.store.put("users_updated", time.time())
        self.log("INFO", f"已读取 {len(clean)} 位成员")
        return {"count": len(clean)}

    def validate_batch(self, payload):
        rows = payload.get("users")
        if not isinstance(rows, list) or not 1 <= len(rows) <= 200:
            raise SyncError("每批请创建 1–200 位成员")
        balance = amount(payload.get("balance", 0))
        concurrency = payload.get("concurrency", 5)
        if type(concurrency) is not int or not 1 <= concurrency <= 10000:
            raise SyncError("成员并发应在 1–10000 之间")
        seen, users = set(), []
        for row in rows:
            if not isinstance(row, dict):
                raise SyncError("每位成员必须包含邮箱等字段")
            email = email_address(row.get("email", ""))
            if email in seen:
                raise SyncError("批次中有重复邮箱，请先移除")
            seen.add(email)
            password = row.get("password") or secrets.token_urlsafe(15)
            if not isinstance(password, str) or not 8 <= len(password) <= 128:
                raise SyncError("成员密码长度应在 8–128 位之间")
            users.append({"email": email, "username": str(row.get("username", ""))[:80], "password": password})
        allowed_groups = payload.get("allowed_groups", [])
        if not isinstance(allowed_groups, list) or any(type(item) is not int or item <= 0 for item in allowed_groups):
            raise SyncError("成员分组应为有效 ID 列表")
        return {"users": users, "balance": balance, "concurrency": concurrency, "allowed_groups": allowed_groups}

    def _batch_users(self, job_id, payload):
        config, client = self._target()
        created, skipped, failed, credentials = [], [], [], []
        with state_lock(config.state_file):
            self.progress("读取已有成员")
            existing = {user["email"].lower() for user in client.list_all("/admin/users")}
            for index, row in enumerate(payload["users"], 1):
                check_cancelled()
                email = row["email"]
                self.progress(f"创建成员 {email}", index, len(payload["users"]))
                if email in existing:
                    skipped.append(email)
                    continue
                try:
                    client.idempotency_key = f"flow-create-{job_id}-{hashlib.sha256(email.encode()).hexdigest()[:16]}"
                    user = client.request("POST", "/admin/users", {
                        **row, "role": "user", "balance": payload["balance"],
                        "concurrency": payload["concurrency"], "allowed_groups": payload["allowed_groups"],
                        "notes": f"[flow-batch:{job_id}]"})
                    created.append({"id": user["id"], "email": email})
                    credentials.append({"email": email, "password": row["password"], "username": row["username"]})
                    self.store.save_artifact(job_id, credentials)
                    self.log("INFO", f"已创建成员 {email}")
                except SyncError as error:
                    failed.append({"email": email, "error": str(error)})
                    self.log("ERROR", f"成员 {email} 创建失败：{error}")
                    if isinstance(error, APIError) and error.status in {401, 403, 429}:
                        failed.extend({"email": pending["email"], "error": "前序请求被拒绝，尚未创建"}
                                      for pending in payload["users"][payload["users"].index(row) + 1:])
                        break
        check_cancelled()
        self._refresh_users()
        return {"created": created, "skipped": skipped, "failures": failed, "failed": len(failed),
                "total": len(payload["users"]), "export_available": bool(credentials)}

    def save_quota_rule(self, patch, persist=True, expected_target_epoch=None):
        if expected_target_epoch is not None and not isinstance(expected_target_epoch, str):
            raise SyncError("目标站点校验参数无效")
        with self.settings_lock:
            if expected_target_epoch is not None and expected_target_epoch != self._target_epoch():
                raise SyncError("本地站点已变更，请刷新成员列表后重新配置重置规则")
            return self._quota_rule(patch, persist)

    def _quota_rule(self, patch, persist):
        rule = quota_rule_normalized(self.store.get("quota_rule"))
        if set(patch) - {"enabled", "timezone", "amount", "scope", "user_ids", "include_admins"}:
            raise SyncError("额度规则包含未知字段")
        if "include_admins" in patch and type(patch["include_admins"]) is not bool:
            raise SyncError("启用状态必须为开关值")
        # 兼容旧版页面提交的 scope=all + include_admins。
        patch = quota_rule_normalized(patch)
        previous = copy.deepcopy(rule)
        rule.update(patch)
        if type(rule["enabled"]) is not bool:
            raise SyncError("启用状态必须为开关值")
        try:
            ZoneInfo(rule["timezone"])
        except (ZoneInfoNotFoundError, TypeError, ValueError):
            raise SyncError("请选择有效的 IANA 时区") from None
        rule["amount"] = amount(rule["amount"])
        if not isinstance(rule["scope"], str) or rule["scope"] not in QUOTA_SCOPES:
            raise SyncError("请选择有效的重置范围")
        if not isinstance(rule["user_ids"], list) or any(type(item) is not int or item <= 0 for item in rule["user_ids"]):
            raise SyncError("成员 ID 列表无效")
        rule["user_ids"] = sorted(set(rule["user_ids"]))
        if rule["enabled"] and rule["scope"] == "selected" and not rule["user_ids"]:
            raise SyncError("请至少选择一位需要重置额度的成员")
        if rule["enabled"] and (not previous["enabled"] or previous["timezone"] != rule["timezone"]):
            rule["next_run_at"] = next_month(utcnow(), rule["timezone"]).isoformat()
        if not rule["enabled"]:
            rule["next_run_at"] = None
        if persist:
            self.store.put("quota_rule", rule)
            self.store.put("quota_rule_version", secrets.token_hex(8))
            self.store.put("quota_retry", None)
            self.log("INFO", "每月余额重置规则已启用" if rule["enabled"] else "每月余额重置规则已停用")
        return rule

    def _reset_balances(self, job_id, payload):
        rule = payload["rule"]
        period = payload.get("period") or f"manual-{job_id}"
        config, client = self._target()
        succeeded, skipped, failures = [], [], []
        retryable, usage_supported = False, True
        totals = {"users": 0, "balance": 0.0, "cost": 0.0, "requests": 0, "tokens": 0, "missing": 0}
        with state_lock(config.state_file):
            self.progress("读取成员列表")
            users = client.list_all("/admin/users")
            selected = quota_targets(rule, users)
            for index, user in enumerate(selected, 1):
                check_cancelled()
                user_id = user["id"]
                label = user.get("email") or f"#{user_id}"
                if self.store.receipt_active(period, user_id):
                    skipped.append(user_id)
                    continue
                # The summary is taken first (and stays interruptible); a failed usage read never holds back the reset.
                since, until = usage_window(rule["timezone"], payload.get("period"), self.store.last_reset(user_id), utcnow())
                usage, models, usage_error = None, [], "本地站点不支持按成员查询用量"
                if usage_supported:
                    self.progress(f"统计成员用量 {label}", index, len(selected))
                    try:
                        usage, models = member_usage(client, user_id, since, until, rule["timezone"])
                        usage_error = None
                    except SyncError as error:
                        if isinstance(error, APIError) and error.status in {404, 405}:
                            usage_supported = False
                            self.log("WARNING", "本地站点不支持按成员查询用量（/admin/dashboard/models），本次只记录重置前余额")
                        else:
                            usage_error = str(error)
                            self.log("WARNING", f"成员 {label} 用量读取失败，继续重置：{error}")
                # Wait out client pacing interruptibly before claiming the receipt so no write starts after stop.
                client.wait_pacing()
                if not self.store.claim_receipt(period, user_id, job_id):
                    skipped.append(user_id)
                    continue
                balance = user.get("balance") if isinstance(user.get("balance"), (int, float)) and not isinstance(user.get("balance"), bool) else None
                self.store.save_reset_summary(job_id, user_id, {
                    "period": period, "state": "running", "amount": rule["amount"], "since": since.isoformat(),
                    "until": until.isoformat(), "balance": balance,
                    "cost": usage["actual_cost"] if usage else None, "requests": usage["requests"] if usage else None,
                    "tokens": usage["total_tokens"] if usage else None,
                }, {"email": user.get("email") or "", "username": user.get("username") or "", "role": user.get("role") or "",
                    "timezone": rule["timezone"], "usage": usage, "models": models, "usage_error": usage_error})
                self.progress(f"重置成员余额 {label}", index, len(selected))
                try:
                    client.idempotency_key = f"flow-reset-{period}-{user_id}"
                    if rule["amount"] == 0:
                        client.request("PUT", f"/admin/users/{user_id}", {"balance": 0})
                    else:
                        client.request("POST", f"/admin/users/{user_id}/balance", {
                            "balance": rule["amount"], "operation": "set",
                            "notes": f"Flow 余额重置 · {period}"})
                    self.store.receipt(period, user_id, "success", job_id)
                    self.store.finish_reset_summary(job_id, user_id, "success")
                    succeeded.append(user_id)
                    totals["users"] += 1
                    totals["balance"] += balance or 0
                    if usage:
                        totals["cost"] += usage["actual_cost"]
                        totals["requests"] += usage["requests"]
                        totals["tokens"] += usage["total_tokens"]
                    else:
                        totals["missing"] += 1
                    spent = f"，本期消费 ${usage['actual_cost']:.2f}" if usage else ""
                    self.log("INFO", f"成员 {user['email']} 余额已重置为 ${rule['amount']:g}（重置前 ${balance or 0:g}{spent}）")
                except JobCancelled:
                    # Raised only before the mutation is dispatched (or after an explicit 401/429 rejection).
                    self.store.release_unstarted_receipt(period, user_id, job_id)
                    raise
                except SyncError as error:
                    # Definite HTTP rejection may be retried; uncertain delivery must be reviewed.
                    definite = isinstance(error, APIError) and error.status < 500
                    retryable = retryable or definite
                    state = "failed" if definite else "uncertain"
                    self.store.receipt(period, user_id, state, job_id, str(error))
                    self.store.finish_reset_summary(job_id, user_id, state, str(error))
                    totals["users"] += 1
                    totals["balance"] += balance or 0
                    if usage:
                        totals["cost"] += usage["actual_cost"]
                        totals["requests"] += usage["requests"]
                        totals["tokens"] += usage["total_tokens"]
                    else:
                        totals["missing"] += 1
                    failures.append({"user_id": user_id, "error": str(error)})
                    self.log("ERROR", f"成员 {user_id} 额度重置失败：{error}")
        check_cancelled()
        self._refresh_users()
        return {"period": period, "amount": rule["amount"], "succeeded": succeeded,
                "skipped": skipped, "failures": failures, "failed": len(failures), "total": len(selected),
                "retryable": retryable, "usage": totals if totals["users"] else None}

    def _monthly_retry(self, payload, needed):
        with self.settings_lock:
            if not needed:
                self.store.put("quota_retry", None)
                return
            current_rule = quota_rule_normalized(self.store.get("quota_rule"))
            current_target = self._effective_target_identity(self.store.get("config"))
            payload_settings = payload.get("_settings") or {}
            payload_target = (
                _normalized_saved_base(payload["target_base"], "TARGET_BASE_URL")
                if payload.get("target_base") else
                (self._effective_target_identity(payload_settings) if payload_settings else current_target))
            current_version = self._quota_rule_version()
            if (not current_rule.get("enabled")
                    or current_target != payload_target
                    or _quota_rule_signature(current_rule) != _quota_rule_signature(payload["rule"])
                    or (payload.get("rule_version") is not None and payload.get("rule_version") != current_version)):
                return
            self.store.put("quota_retry", {
                "period": payload["period"], "rule": payload["rule"],
                "rule_version": current_version, "target_base": current_target,
                "retry_at": time.time() + 300,
            })

    def _scheduler(self):
        while not self.stop.wait(5):
            try:
                self.tick()
            except Exception as error:
                self.log("ERROR", f"调度暂未完成（{type(error).__name__}），稍后自动重试")

    def tick(self, now=None):
        with self.settings_lock:
            self._tick(now)

    def _tick(self, now=None):
        with self.pending_lock:
            if self.draining or self.closing:
                return
        now = now or utcnow()
        rule = quota_rule_normalized(self.store.get("quota_rule"))
        retry = self.store.get("quota_retry")
        if retry and retry["retry_at"] <= now.timestamp():
            period = now.astimezone(ZoneInfo(retry["rule"]["timezone"])).strftime("%Y-%m")
            self.store.put("quota_retry", None)
            current_version = self._quota_rule_version()
            if (rule["enabled"] and period == retry["period"]
                    and self.config().effective_target_identity_base == retry["target_base"]
                    and _quota_rule_signature(rule) == _quota_rule_signature(retry["rule"])
                    and (retry.get("rule_version") is None or retry.get("rule_version") == current_version)):
                try:
                    self.submit("quota_reset", {"rule": retry["rule"], "period": period, "rule_version": current_version})
                except SyncError:
                    retry["retry_at"] = now.timestamp() + 300
                    self.store.put("quota_retry", retry)
        if rule["enabled"] and rule.get("next_run_at") and datetime.fromisoformat(rule["next_run_at"]) <= now:
            period = now.astimezone(ZoneInfo(rule["timezone"])).strftime("%Y-%m")
            key = f"monthly-reset:{period}"
            job_id = self.submit("quota_reset", {"rule": rule, "period": period}, key)
            rule["next_run_at"] = next_month(now, rule["timezone"]).isoformat()
            self.store.put("quota_rule", rule)
            self.log("INFO", f"本月余额重置已排入任务 · {period}", job_id)
        values = self.store.get("config")
        for key, rule in self._rules(values).items():
            should_check = rule["enabled"] and values["sync_accounts"]
            if not should_check:
                continue
            mode = self._due_stable_mode(key, now.timestamp())
            if not mode:
                continue
            with self.pending_lock:
                idle = not self.busy
            if not idle:
                continue  # remote work is serial; the next tick tries again
            try:
                self.submit(rule["strategy"], {"mode": mode, "platform": rule["platform"]})
            except SyncError:
                continue
            # Successful jobs replace these retries with the configured detection cadence.
            schedule = self.store.get(key + "_schedule") or {}
            retry_at = now.timestamp() + rule["retry_minutes"] * 60
            for check, entry, _ in CADENCE[rule["strategy"]]:
                if mode == "ranking" or check == mode:
                    schedule[entry] = retry_at
            self.store.put(key + "_schedule", schedule)
        scheduled = self.store.get("sync_schedule", {"next_run": time.time() + 1800})
        if values["sync_enabled"] and scheduled["next_run"] <= now.timestamp():
            try:
                self.submit("sync")
                self.store.put("sync_schedule", {"next_run": now.timestamp() + values["interval_minutes"] * 60})
            except SyncError:
                pass

    def overview(self):
        with self.settings_lock:
            config = self.public_config()
            config_revision = self._config_revision()
            quota_rule_version = self._quota_rule_version()
            target_epoch = self._target_epoch()
            rules = self._rules(self.store.get("config"))
            identity = self.upstream_identity_info()
            target_identity = self.target_identity_info()
        report = self.store.get("report", {})
        groups = self.store.get("groups", [])
        states = {status: sum(group["status"] == status for group in groups) for status in ("active", "inactive", "pending")}
        stable = {key: self.store.get(key) or {} for key in rules}
        key_ids = {group["key_id"] for group in groups if group.get("key_id")}
        stable_models = 0
        for status in stable.values():
            if status.get("local_group_id") and status.get("status") in states:
                states[status["status"]] += 1
            key_ids.update(status.get("retained_key_ids", []))
            stable_models += len(status.get("models", [])) if status.get("status") == "active" else 0
        return {"config": config, "config_revision": config_revision, "quota_rule_version": quota_rule_version,
                "target_epoch": target_epoch,
                "upstream_identity": identity, "target_identity": target_identity,
                "stats": {**states, "visible": report.get("visible_groups", 0),
                                             "models": sum(len(group.get("models", [])) for group in groups if group["status"] == "active") +
                                                       stable_models,
                                             "excluded": len(report.get("excluded", [])),
                                             "keys": len(key_ids)},
                "report": {key: report.get(key) for key in ("at", "pending", "warnings", "errors", "usable_groups", "usable_models")},
                "next_sync": self.store.get("sync_schedule", {}).get("next_run"),
                "provider_options": self.store.get("report", {}).get("provider_options", list(PLATFORMS)),
                "stable_groups": [{"key": key, "label": rule_label(rule), "rule": rule, "status": stable[key],
                                   "schedule": self.store.get(key + "_schedule") or {}} for key, rule in rules.items()],
                "stable_defaults": DEFAULTS, "low_cost_weight_defaults": dict(DEFAULT_WEIGHTS),
                "connections": {side: self.store.get("connection_" + side) for side in ("upstream", "target")},
                "jobs": self.store.jobs(10), "quota_rule": self.store.get("quota_rule"),
                "server_time": time.time(), "timezone": "Asia/Shanghai"}

    def export_csv(self, job_id):
        artifact = self.store.artifact(job_id)
        if artifact is None:
            raise SyncError("该任务没有可下载的成员凭据")
        output = io.StringIO()
        writer = csv.DictWriter(output, fieldnames=["email", "password", "username"])
        writer.writeheader()
        for row in artifact:
            # Spreadsheet formula injection protection for arbitrary display names.
            writer.writerow({key: "'" + value if value.startswith(("=", "+", "-", "@")) else value
                             for key, value in row.items()})
        self.log("INFO", "已导出批次成员凭据", job_id)
        return "\ufeff" + output.getvalue()
