#!/usr/bin/env python3
"""Synchronize usable AIHub/Sub2API groups, multipliers and model allowlists.

Uses the configuration saved by the Web console. Defaults to a preview; --apply enables writes.
"""

from __future__ import annotations

import argparse
import contextlib
import errno
import hashlib
import http.client
import io
import ipaddress
import json
import logging
import math
import os
import re
import select
import signal
import socket
import ssl
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any

from provider_ranking import PLATFORM_LABELS, PLATFORMS, finite, rank_metadata, ranked_items, visible

LOG = logging.getLogger("sub2api-sync")
# What the running job is doing right now. Never printed or stored as log lines;
# the Web worker shows it as live job status, the CLI ignores it.
PROGRESS = logging.getLogger("sub2api-sync.progress")
PROGRESS.propagate = False
USER_AGENT = "sub2api-sync/0.1"
MAX_BODY_BYTES = 32 * 1024 * 1024
ROLE_LABELS = {"upstream": "上游", "target": "本地"}
PROVIDERS_RETRY_DELAYS = (5, 10, 20)
PROBE_REFRESH_REASONS = {"availability_unknown", "probe_expired"}
DEFAULT_PROVIDERS_MIN_GROUPS = 10
# A routed model the hall stops declaring stays allowed this long. The hall's model list can briefly
# leave out a model the channel still serves; dropping it at once cuts users off until the next run.
MODEL_RETENTION_SECONDS = 6 * 3600
UNCONFIRMED_ENDPOINT_KEY = "转发账号上游地址仍为旧域名，但无法确认当前上游 Key，暂未更新"


def progress(step: str, done: int | None = None, total: int | None = None) -> None:
    """Report the current step; `done`/`total` count items such as groups or members."""
    PROGRESS.info("%s", step, extra={"progress": {"step": step, "done": done, "total": total}})


def progress_request(role: str = "", method: str = "", path: str = "") -> None:
    """Report the HTTP request being waited on; no arguments means it finished."""
    request = f"{ROLE_LABELS.get(role, role)} {method} {path.split('?')[0]}" if method else None
    PROGRESS.info("%s", request or "", extra={"request": request})


class SyncError(Exception):
    """A diagnostic that is safe to display without exposing credentials."""


class JobCancelled(Exception):
    """Cooperative cancellation signal; intentionally NOT a SyncError so per-item handlers never swallow it."""


_REAL_SLEEP = time.sleep
_CANCEL_STATE = threading.local()
_SOCKET_POLL_SLICE = 0.2
_DNS_SLOTS = threading.Semaphore(8)
_CONNECT_IN_PROGRESS = {
    code for code in (
        getattr(errno, "EINPROGRESS", None),
        getattr(errno, "EWOULDBLOCK", None),
        getattr(errno, "EAGAIN", None),
        getattr(errno, "WSAEWOULDBLOCK", None),
        getattr(errno, "WSAEINPROGRESS", None),
        getattr(errno, "WSAEALREADY", None),
    ) if code is not None
}


def _close_socket_quietly(sock: socket.socket | None) -> None:
    if sock is None:
        return
    try:
        sock.close()
    except OSError:
        pass


class CancellationToken:
    """Thread-safe cooperative cancellation flag shared by a single worker job."""

    def __init__(self):
        self._event = threading.Event()
        self._lock = threading.Lock()
        self.reason = "已停止任务以便保存配置"

    def is_cancelled(self) -> bool:
        return self._event.is_set()

    def raise_if_cancelled(self) -> None:
        if self._event.is_set():
            raise JobCancelled(self.reason)

    def wait(self, seconds: float) -> bool:
        return self._event.wait(seconds)

    def cancel(self, reason: str | None = None) -> None:
        with self._lock:
            if reason:
                self.reason = reason
            self._event.set()


def set_cancel_token(token: CancellationToken | None) -> None:
    _CANCEL_STATE.token = token
    _CANCEL_STATE.defer_depth = 0


@contextlib.contextmanager
def defer_cancellation():
    """Defer cooperative cancellation during atomic mutation + local receipt/state commit sections."""
    depth = getattr(_CANCEL_STATE, "defer_depth", 0)
    _CANCEL_STATE.defer_depth = depth + 1
    try:
        yield
    finally:
        _CANCEL_STATE.defer_depth = depth


def _active_cancel_token() -> CancellationToken | None:
    if getattr(_CANCEL_STATE, "defer_depth", 0) > 0:
        return None
    return getattr(_CANCEL_STATE, "token", None)


def check_cancelled() -> None:
    token = _active_cancel_token()
    if token is not None:
        token.raise_if_cancelled()


def sleep_interruptible(seconds: float) -> None:
    check_cancelled()
    if seconds <= 0:
        return
    token = _active_cancel_token()
    if token is None or time.sleep is not _REAL_SLEEP:
        time.sleep(seconds)
        check_cancelled()
        return
    if token.wait(seconds):
        raise JobCancelled(token.reason)


class ProviderCountError(SyncError):
    """A suspiciously small hall response, including a self-consistent total=0/1."""


class APIError(SyncError):
    def __init__(self, status: int, method: str, path: str, code: str = "",
                 retry_after: float = 0):
        self.status = status
        self.retry_after = retry_after
        self.code = re.sub(r"[^A-Za-z0-9_-]", "", str(code))[:80]
        self.key_creation_limited = (method == "POST" and path.split("?")[0] == "/keys" and self.code in {
            "API_KEY_CREATE_RATE_LIMITED", "API_KEY_COUNT_EXCEEDED"})
        hint = ""
        if self.key_creation_limited and self.code == "API_KEY_COUNT_EXCEEDED":
            hint = "；上游 Key 数量已达上限，保留已有 Key，继续同步可复用 Key 的分组"
        elif status == 409 and method == "POST" and path.split("?")[0] == "/admin/groups" and self.code == "GROUP_EXISTS":
            hint = "；本地已存在同名分组（若只是更换了同一上游站点的域名，请在「连接配置」中沿用原站点身份，避免重建重复分组）"
        elif status == 403:
            hint = "；请检查管理密钥的分组、账号权限，自动创建分组可能需要全权访问"
        elif status == 429:
            hint = "；接口已限流，后续周期会继续处理剩余分组"
        super().__init__(f"{method} {path.split('?')[0]}: HTTP {status} {self.code}{hint}")


def as_int(value: str, name: str, minimum: int = 1) -> int:
    try:
        result = int(value)
    except ValueError:
        raise SyncError(f"{name} 必须为整数") from None
    if result < minimum:
        raise SyncError(f"{name} 必须 >= {minimum}")
    return result


def multiplier(value: Any, name: str = "倍率") -> Decimal:
    try:
        result = Decimal(str(value))
    except (InvalidOperation, ValueError):
        raise SyncError(f"{name} 必须为非负数字") from None
    if not result.is_finite() or result < 0 or result > Decimal("999999.9999"):
        raise SyncError(f"{name} 超出范围")
    return result


def scaled_rate(value: Any, factor: Decimal) -> float:
    rate = multiplier(value) * factor
    rate = rate.quantize(Decimal("0.0001"), rounding=ROUND_HALF_UP)
    return float(multiplier(rate))


def normalize_base(value: str, name: str) -> tuple[str, str]:
    invalid = f"{name} 必须是 http(s) 站点地址，不带账号、查询参数或片段"
    if not isinstance(value, str):
        raise SyncError(invalid)
    value = value.rstrip("/")
    try:
        parsed = urllib.parse.urlsplit(value)
        host, port = parsed.hostname, parsed.port
    except ValueError:
        raise SyncError(invalid) from None
    if (parsed.scheme not in {"http", "https"} or not host or port == 0 or parsed.username is not None
            or parsed.password is not None or parsed.query or parsed.fragment):
        raise SyncError(invalid)
    if value.endswith("/api/v1"):
        return value[:-7], value
    return value, value + "/api/v1"


def canonical_endpoint(api_url: str) -> tuple[str, str, int, str]:
    parsed = urllib.parse.urlsplit(api_url)
    scheme = parsed.scheme.lower()
    host = (parsed.hostname or "").lower().rstrip(".")
    if host == "localhost":
        host = "127.0.0.1"
    elif host:
        try:
            address = ipaddress.ip_address(host)
            host = "127.0.0.1" if address.is_loopback else address.compressed
        except ValueError:
            pass
    return scheme, host, parsed.port or (443 if scheme == "https" else 80), parsed.path.rstrip("/")


def _config_token_digest(access_token: str, refresh_token: str) -> str:
    return hashlib.sha256(f"{access_token}|{refresh_token}".encode()).hexdigest() if access_token or refresh_token else ""


def _profile_id(upstream_base: str, upstream_email: str, target_base: str) -> str:
    return hashlib.sha256("|".join((upstream_base, upstream_email, target_base)).encode()).hexdigest()[:16]


def _read_matching_profile(path: Path, identity: dict[str, str]) -> dict[str, Any] | None:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError, RecursionError):
        return None
    if (isinstance(data, dict) and type(data.get("version")) is int and data["version"] == 1
            and data.get("identity") == identity and isinstance(data.get("sessions"), dict)
            and isinstance(data.get("groups"), dict)):
        return data
    return None


def _profile_has_routes(data: dict[str, Any]) -> bool:
    groups = data.get("groups")
    if isinstance(groups, dict) and any(
            isinstance(entry, dict) and (entry.get("local_group_id") or entry.get("local_account_id")
                                         or entry.get("upstream_key_id"))
            for entry in groups.values()):
        return True
    return any(key.startswith(("low_cost", "best_source")) and isinstance(entry, dict)
               and (entry.get("local_group_id") or entry.get("local_account_id") or entry.get("upstream_id"))
               for key, entry in data.items())


DEFAULT_ACCOUNT_CONCURRENCY = 100
LEGACY_DEFAULT_CONCURRENCY = 3
# AIHub bills these platforms at the vendors' RMB list figures; mirror its model prices by default.
DEFAULT_PRICE_SYNC_PLATFORMS = ("deepseek", "zhipu", "kimi")


def account_concurrency(values: dict[str, Any]) -> int:
    """Forwarding-account concurrency from Web settings.

    The setting used to be `concurrency` with a default of 3. An untouched old
    default moves to the new default; a value the user changed is kept.
    """
    if "account_concurrency" in values:
        return values["account_concurrency"]
    legacy = values.get("concurrency")
    if type(legacy) is int and legacy != LEGACY_DEFAULT_CONCURRENCY:
        return legacy
    return DEFAULT_ACCOUNT_CONCURRENCY


def platform_limits(values: dict[str, Any]) -> dict[str, int]:
    """Platforms to sync with their own top N (0 = no limit) from Web settings.

    Settings used to hold one platform list and one shared N; each selected platform
    keeps that N (a former "all platforms combined" N becomes a per-platform N).
    """
    if "sync_platform_limits" in values:
        return dict(values["sync_platform_limits"])
    top_n = values.get("sync_top_n", 0)
    return {platform: top_n for platform in PLATFORMS if platform in values.get("sync_platforms", ["openai"])}


@dataclass
class Config:
    upstream_base: str
    target_base: str
    upstream_email: str = ""
    upstream_password: str = field(default="", repr=False)
    upstream_access_token: str = field(default="", repr=False)
    upstream_refresh_token: str = field(default="", repr=False)
    target_admin_api_key: str = field(default="", repr=False)
    target_email: str = ""
    target_password: str = field(default="", repr=False)
    target_access_token: str = field(default="", repr=False)
    target_refresh_token: str = field(default="", repr=False)
    interval: int = 1800
    group_ids: set[int] = field(default_factory=set)
    # Platform -> sync only its top N groups in the hall's default order; 0 = no limit.
    sync_limits: dict[str, int] = field(default_factory=lambda: {"openai": 0})
    # Platforms whose local groups bill at the upstream hall's model prices.
    price_sync_platforms: set[str] = field(default_factory=lambda: set(DEFAULT_PRICE_SYNC_PLATFORMS))
    prefix: str = "upstream-"
    rate_factor: Decimal = Decimal("1.0")
    sync_accounts: bool = True
    auto_create_keys: bool = True
    concurrency: int = DEFAULT_ACCOUNT_CONCURRENCY
    priority: int = 50
    dry_run: bool = True
    timeout: int = 30
    state_file: Path = Path("data/sync-state.json")
    report_file: Path = Path("data/last-report.json")
    providers_path: str = "/api/v2/public/providers"
    providers_min_groups: int = DEFAULT_PROVIDERS_MIN_GROUPS
    max_new_keys: int = 50
    disable_unavailable: bool = False  # Legacy setting, ignored: synchronization never disables routes.
    request_interval: float = 1.1
    rate_limit_retries: int = 2
    upstream_identity_base: str = ""
    target_identity_base: str = ""
    target_key_prefix: str = ""
    upstream_api: str = field(init=False)
    target_api: str = field(init=False)
    upstream_identity_api: str = field(init=False)
    _target_identity_api: str = field(init=False, default="")

    @property
    def sync_platforms(self) -> set[str]:
        return set(self.sync_limits)

    @property
    def effective_upstream_identity_base(self) -> str:
        return self.upstream_identity_base or self.upstream_base

    @property
    def effective_target_identity_base(self) -> str:
        return self.target_identity_base or self.target_base

    @property
    def target_identity_api(self) -> str:
        return self._target_identity_api or self.target_api

    @property
    def effective_target_id(self) -> str:
        return self.target_key_prefix or hashlib.sha256(self.target_identity_api.encode()).hexdigest()[:12]

    def __post_init__(self) -> None:
        self.upstream_base, self.upstream_api = normalize_base(
            self.upstream_base, "UPSTREAM_BASE_URL")
        self.target_base, self.target_api = normalize_base(self.target_base, "TARGET_BASE_URL")
        if not isinstance(self.upstream_identity_base, str):
            raise SyncError("UPSTREAM_IDENTITY_BASE_URL 必须为文本")
        self.upstream_identity_base = self.upstream_identity_base.strip()
        self.upstream_identity_api = self.upstream_api
        if self.upstream_identity_base:
            self.upstream_identity_base, self.upstream_identity_api = normalize_base(
                self.upstream_identity_base, "UPSTREAM_IDENTITY_BASE_URL")
            if self.upstream_identity_base == self.upstream_base:
                self.upstream_identity_base = ""
        if not isinstance(self.target_identity_base, str):
            raise SyncError("TARGET_IDENTITY_BASE_URL 必须为文本")
        self.target_identity_base = self.target_identity_base.strip()
        self._target_identity_api = ""
        if self.target_identity_base:
            self.target_identity_base, self._target_identity_api = normalize_base(
                self.target_identity_base, "TARGET_IDENTITY_BASE_URL")
            if self.target_identity_base == self.target_base:
                self.target_identity_base = ""
                self._target_identity_api = ""
        if not isinstance(self.target_key_prefix, str):
            raise SyncError("原本地 Key 前缀必须为文本")
        self.target_key_prefix = self.target_key_prefix.strip().lower()
        if self.target_key_prefix:
            if not re.fullmatch(r"[0-9a-f]{12}", self.target_key_prefix):
                raise SyncError("原本地 Key 前缀必须为 12 位小写十六进制字符")
            derived_id = hashlib.sha256(self.target_identity_api.encode()).hexdigest()[:12]
            if self.target_key_prefix == derived_id:
                self.target_key_prefix = ""
        upstream_endpoints = {canonical_endpoint(self.upstream_api), canonical_endpoint(self.upstream_identity_api)}
        target_endpoints = {canonical_endpoint(self.target_api), canonical_endpoint(self.target_identity_api)}
        if upstream_endpoints & target_endpoints:
            raise SyncError("上游与目标站点不能相同")
        if len(self.prefix) > 50:
            raise SyncError("GROUP_NAME_PREFIX 不能超过 50 个字符")
        if not self.sync_platforms <= set(PLATFORMS):
            raise SyncError("同步平台无效")
        if any(type(limit) is not int or not 0 <= limit <= 10000 for limit in self.sync_limits.values()):
            raise SyncError("同步前 N 个必须为 0–10000 的整数，0 表示不限制")
        if not self.price_sync_platforms <= set(PLATFORMS):
            raise SyncError("价格同步平台无效")
        if not 0 <= self.request_interval <= 60:
            raise SyncError("REQUEST_MIN_INTERVAL_SECONDS 必须在 0–60 之间")
        if not self.providers_path.startswith("/") or self.providers_path.startswith("//"):
            raise SyncError("PROVIDERS_API_PATH 必须是上游站点内的绝对路径")
        if type(self.providers_min_groups) is not int or not 0 <= self.providers_min_groups <= 10000:
            raise SyncError("监测渠道最少数量应为 0–10000 的整数，0 表示关闭数量校验")

    @classmethod
    def from_web(cls, values: dict[str, Any], directory: Path) -> Config:
        upstream_base, upstream_api = normalize_base(values["upstream_base"], "UPSTREAM_BASE_URL")
        raw_identity = values.get("upstream_identity_base", "")
        if not isinstance(raw_identity, str):
            raise SyncError("UPSTREAM_IDENTITY_BASE_URL 必须为文本")
        raw_identity = raw_identity.strip()
        identity_base, identity_api = (normalize_base(raw_identity, "UPSTREAM_IDENTITY_BASE_URL")
                                       if raw_identity else (upstream_base, upstream_api))
        target_base, target_api = normalize_base(values["target_base"], "TARGET_BASE_URL")
        raw_target_identity = values.get("target_identity_base", "")
        if not isinstance(raw_target_identity, str):
            raise SyncError("TARGET_IDENTITY_BASE_URL 必须为文本")
        raw_target_identity = raw_target_identity.strip()
        target_identity_base, target_identity_api = (
            normalize_base(raw_target_identity, "TARGET_IDENTITY_BASE_URL")
            if raw_target_identity else (target_base, target_api))
        email = values.get("upstream_email", "")
        if not isinstance(email, str):
            raise SyncError("UPSTREAM_EMAIL 必须为文本")
        profile = _profile_id(identity_base, email, target_identity_base)
        profiles = directory / "profiles"
        canonical_path = profiles / profile / "state.json"
        identity = {"upstream_api": identity_api, "upstream_email": email, "target_api": target_identity_api}
        canonical_data = _read_matching_profile(canonical_path, identity) if canonical_path.exists() else None
        if not canonical_path.exists() or (canonical_data is not None and not _profile_has_routes(canonical_data)):
            # An older Web/CLI could hash either configured URL with its /api/v1 suffix.
            # Keep finding that profile after a normalized save or same-site domain move.
            legacy_ids = []
            if not raw_identity and not raw_target_identity:
                legacy_ids.append(_profile_id(values["upstream_base"].rstrip("/"), email,
                                              values["target_base"].rstrip("/")))
            legacy_ids.extend(_profile_id(base, email, target) for base, target in (
                (identity_api, target_identity_base), (identity_base, target_identity_api),
                (identity_api, target_identity_api)))
            for legacy in dict.fromkeys(legacy_ids):
                if legacy == profile:
                    continue
                legacy_data = _read_matching_profile(profiles / legacy / "state.json", identity)
                if legacy_data is not None and (not canonical_path.exists() or _profile_has_routes(legacy_data)):
                    profile = legacy
                    break
        return cls(
            upstream_base=values["upstream_base"], target_base=values["target_base"],
            upstream_email=values["upstream_email"], upstream_password=values["upstream_password"],
            upstream_access_token=values["upstream_access_token"] if values["upstream_auth_mode"] == "session" else "",
            upstream_refresh_token=values["upstream_refresh_token"] if values["upstream_auth_mode"] == "session" else "",
            target_admin_api_key=values["target_admin_api_key"] if values["target_auth_mode"] == "key" else "",
            target_email=values["target_email"], target_password=values["target_password"],
            target_access_token=values["target_access_token"] if values["target_auth_mode"] == "session" else "",
            target_refresh_token=values["target_refresh_token"] if values["target_auth_mode"] == "session" else "",
            interval=values["interval_minutes"] * 60, group_ids=set(values["group_ids"]),
            sync_limits=platform_limits(values),
            price_sync_platforms=set(values.get("price_sync_platforms", DEFAULT_PRICE_SYNC_PLATFORMS)),
            prefix=values["prefix"], rate_factor=Decimal(str(values["rate_factor"])),
            sync_accounts=values["sync_accounts"], auto_create_keys=values["auto_create_keys"],
            concurrency=account_concurrency(values), priority=values["priority"], timeout=values["timeout"],
            dry_run=False, state_file=profiles / profile / "state.json",
            report_file=profiles / profile / "report.json",
            providers_path=values["providers_path"], max_new_keys=values["max_new_keys"],
            providers_min_groups=values.get("providers_min_groups", DEFAULT_PROVIDERS_MIN_GROUPS),
            disable_unavailable=values["disable_unavailable"], request_interval=values["request_interval"],
            upstream_identity_base=raw_identity, target_identity_base=raw_target_identity,
            target_key_prefix=values.get("target_key_prefix", ""),
        )

    def has_target_auth(self) -> bool:
        return bool(self.target_admin_api_key or self.target_access_token
                    or self.target_refresh_token or (self.target_email and self.target_password))


def write_private_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary = tempfile.mkstemp(prefix=path.name + ".", dir=path.parent)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
            json.dump(value, handle, ensure_ascii=False, indent=2, allow_nan=False)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        # Windows readers or file scanners can briefly deny an atomic replacement.
        # Retry only the local replacement, never a remote API mutation.
        for attempt in range(5):
            try:
                os.replace(temporary, path)
                break
            except PermissionError:
                if attempt == 4:
                    raise
                time.sleep(0.05 * 2 ** attempt)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


class State:
    def __init__(self, config: Config):
        self.path = config.state_file
        identity = {"upstream_api": config.upstream_identity_api,
                    "upstream_email": config.upstream_email, "target_api": config.target_identity_api}
        self.data: dict[str, Any] = {
            "version": 1, "identity": identity, "sessions": {}, "groups": {}}
        if self.path.exists():
            try:
                self.data = json.loads(self.path.read_text(encoding="utf-8"))
            except (ValueError, OSError):
                raise SyncError("状态文件无法读取；请恢复备份或指定新的 STATE_FILE") from None
            if self.data.get("identity") != identity or self.data.get("version") != 1:
                raise SyncError("状态文件属于其他站点或账号；请使用独立的 STATE_FILE")
        if not isinstance(self.data.get("groups"), dict) or not isinstance(
                self.data.get("sessions"), dict):
            raise SyncError("状态文件结构无效")

    def save(self) -> None:
        write_private_json(self.path, self.data)


@contextlib.contextmanager
def state_lock(path: Path):
    """OS releases the lock after a crash; keep the inode to avoid lock-file races."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.with_suffix(path.suffix + ".lock").open("a+b") as handle:
        handle.seek(0)
        if not handle.read(1):
            handle.write(b"0")
            handle.flush()
        handle.seek(0)
        try:
            if os.name == "nt":
                import msvcrt
                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            raise SyncError("已有同步进程使用此状态文件，本轮退出") from None
        try:
            yield
        finally:
            if os.name == "nt":
                handle.seek(0)
                msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(handle, fcntl.LOCK_UN)


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def _resolved_timeout(timeout) -> float | None:
    if timeout is socket._GLOBAL_DEFAULT_TIMEOUT:
        return socket.getdefaulttimeout()
    return timeout


def _connect_interruptible(sock: socket.socket, sa, timeout: float | None,
                           cancel_token: CancellationToken) -> None:
    deadline = None if timeout is None else time.monotonic() + timeout
    sock.setblocking(False)
    err = sock.connect_ex(sa)
    if err in _CONNECT_IN_PROGRESS:
        while True:
            cancel_token.raise_if_cancelled()
            if deadline is not None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("timed out")
                step = min(_SOCKET_POLL_SLICE, remaining)
            else:
                step = _SOCKET_POLL_SLICE
            _, writable, errored = select.select([], [sock], [sock], step)
            if writable or errored:
                err = sock.getsockopt(socket.SOL_SOCKET, socket.SO_ERROR)
                break
    if err != 0:
        raise OSError(err, os.strerror(err))
    sock.settimeout(timeout)


def _resolve_address_interruptible(host: str, port, timeout: float | None,
                                   cancel_token: CancellationToken):
    cancel_token.raise_if_cancelled()
    try:
        ipaddress.ip_address(host.strip("[]"))
    except ValueError:
        pass
    else:
        return socket.getaddrinfo(host, port, 0, socket.SOCK_STREAM)
    if not _DNS_SLOTS.acquire(blocking=False):
        raise OSError("DNS 解析繁忙，请稍后重试")
    done = threading.Event()
    outcome: dict[str, Any] = {}

    def lookup():
        try:
            outcome["result"] = socket.getaddrinfo(host, port, 0, socket.SOCK_STREAM)
        except OSError as exc:
            outcome["error"] = exc
        finally:
            done.set()
            _DNS_SLOTS.release()

    try:
        threading.Thread(target=lookup, name="flow-dns", daemon=True).start()
    except BaseException:
        _DNS_SLOTS.release()
        raise
    deadline = None if timeout is None else time.monotonic() + timeout
    while not done.is_set():
        cancel_token.raise_if_cancelled()
        if deadline is not None:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("timed out")
            step = min(_SOCKET_POLL_SLICE, remaining)
        else:
            step = _SOCKET_POLL_SLICE
        done.wait(step)
    cancel_token.raise_if_cancelled()
    if "error" in outcome:
        raise outcome["error"]
    return outcome["result"]


def _create_abortable_connection(address, timeout, source_address, cancel_token: CancellationToken):
    cancel_token.raise_if_cancelled()
    resolved_timeout = _resolved_timeout(timeout)
    host, port = address
    err = None
    for res in _resolve_address_interruptible(host, port, resolved_timeout, cancel_token):
        cancel_token.raise_if_cancelled()
        af, socktype, proto, _, sa = res
        sock = None
        try:
            sock = socket.socket(af, socktype, proto)
            if source_address:
                sock.bind(source_address)
            _connect_interruptible(sock, sa, resolved_timeout, cancel_token)
            return sock
        except JobCancelled:
            _close_socket_quietly(sock)
            raise
        except OSError as exc:
            err = exc
            _close_socket_quietly(sock)
            cancel_token.raise_if_cancelled()
    if err is not None:
        raise err
    raise OSError("getaddrinfo returns an empty list")


class _AbortableSocket:
    """Timeout-sliced socket proxy for read-only GET requests; exits within <=0.2s on cancellation."""

    def __init__(self, sock: socket.socket, cancel_token: CancellationToken, timeout: float | None):
        self._sock = sock
        self._token = cancel_token
        self._timeout = timeout
        self._io_refs = 0
        self._closed = False

    def _slice_timeout(self, deadline: float | None) -> float:
        if deadline is None:
            return _SOCKET_POLL_SLICE
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("timed out")
        return min(_SOCKET_POLL_SLICE, remaining)

    def _deadline(self) -> float | None:
        return None if self._timeout is None else time.monotonic() + self._timeout

    def recv(self, bufsize: int, flags: int = 0) -> bytes:
        deadline = self._deadline()
        while True:
            self._token.raise_if_cancelled()
            self._sock.settimeout(self._slice_timeout(deadline))
            try:
                return self._sock.recv(bufsize, flags)
            except TimeoutError:
                self._token.raise_if_cancelled()

    def recv_into(self, buffer, nbytes: int = 0, flags: int = 0) -> int:
        deadline = self._deadline()
        while True:
            self._token.raise_if_cancelled()
            self._sock.settimeout(self._slice_timeout(deadline))
            try:
                return self._sock.recv_into(buffer, nbytes, flags)
            except TimeoutError:
                self._token.raise_if_cancelled()

    def send(self, data, flags: int = 0) -> int:
        deadline = self._deadline()
        while True:
            self._token.raise_if_cancelled()
            self._sock.settimeout(self._slice_timeout(deadline))
            try:
                return self._sock.send(data, flags)
            except TimeoutError:
                self._token.raise_if_cancelled()

    def sendall(self, data, flags: int = 0) -> None:
        view = memoryview(data)
        if view.ndim != 1 or view.format != "B":
            view = view.cast("B")
        deadline = self._deadline()
        while view:
            self._token.raise_if_cancelled()
            self._sock.settimeout(self._slice_timeout(deadline))
            try:
                sent = self._sock.send(view, flags)
            except TimeoutError:
                self._token.raise_if_cancelled()
                continue
            if sent == 0:
                raise ConnectionResetError("socket connection broken")
            view = view[sent:]

    def makefile(self, mode="r", buffering=None, *, encoding=None, errors=None, newline=None):
        if not set(mode) <= {"r", "w", "b"}:
            raise ValueError(f"invalid mode {mode!r} (only r, w, b allowed)")
        writing = "w" in mode
        reading = "r" in mode or not writing
        binary = "b" in mode
        rawmode = ("r" if reading else "") + ("w" if writing else "")
        raw = socket.SocketIO(self, rawmode)
        self._io_refs += 1
        if buffering is None or buffering < 0:
            buffering = io.DEFAULT_BUFFER_SIZE
        if buffering == 0:
            if not binary:
                raise ValueError("unbuffered streams must be binary")
            return raw
        if reading and writing:
            buf = io.BufferedRWPair(raw, raw, buffering)
        elif reading:
            buf = io.BufferedReader(raw, buffering)
        else:
            buf = io.BufferedWriter(raw, buffering)
        if binary:
            return buf
        text = io.TextIOWrapper(buf, io.text_encoding(encoding), errors, newline)
        text.mode = mode
        return text

    def _decref_socketios(self) -> None:
        if self._io_refs > 0:
            self._io_refs -= 1
        if self._closed and self._io_refs <= 0:
            self._sock.close()

    def close(self) -> None:
        self._closed = True
        if self._io_refs <= 0:
            self._sock.close()

    def settimeout(self, value: float | None) -> None:
        self._timeout = value

    def gettimeout(self) -> float | None:
        return self._timeout

    def fileno(self) -> int:
        return self._sock.fileno()

    def shutdown(self, how: int) -> None:
        self._sock.shutdown(how)

    def __getattr__(self, name: str):
        return getattr(self._sock, name)


def _handshake_interruptible(ssl_sock: ssl.SSLSocket, timeout: float | None,
                             cancel_token: CancellationToken) -> None:
    deadline = None if timeout is None else time.monotonic() + timeout
    while True:
        cancel_token.raise_if_cancelled()
        if deadline is not None:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("timed out")
            step = min(_SOCKET_POLL_SLICE, remaining)
        else:
            step = _SOCKET_POLL_SLICE
        ssl_sock.settimeout(step)
        try:
            ssl_sock.do_handshake()
            return
        except TimeoutError:
            cancel_token.raise_if_cancelled()
        except ssl.SSLWantReadError:
            select.select([ssl_sock], [], [], step)
        except ssl.SSLWantWriteError:
            select.select([], [ssl_sock], [], step)


class _AbortableHTTPConnection(http.client.HTTPConnection):
    def __init__(self, host, port=None, timeout=socket._GLOBAL_DEFAULT_TIMEOUT,
                 source_address=None, blocksize=8192, *, cancel_token: CancellationToken):
        super().__init__(host, port=port, timeout=timeout, source_address=source_address, blocksize=blocksize)
        self._cancel_token = cancel_token

    def connect(self):
        resolved_timeout = _resolved_timeout(self.timeout)
        raw_sock = _create_abortable_connection(
            (self.host, self.port), resolved_timeout, self.source_address, self._cancel_token)
        self.sock = _AbortableSocket(raw_sock, self._cancel_token, resolved_timeout)
        if self._tunnel_host:
            self._tunnel()


class _AbortableHTTPSConnection(http.client.HTTPSConnection):
    def __init__(self, host, port=None, timeout=socket._GLOBAL_DEFAULT_TIMEOUT,
                 source_address=None, *, context=None, blocksize=8192, cancel_token: CancellationToken):
        super().__init__(host, port=port, timeout=timeout, source_address=source_address,
                         context=context, blocksize=blocksize)
        self._cancel_token = cancel_token

    def connect(self):
        resolved_timeout = _resolved_timeout(self.timeout)
        raw_sock = _create_abortable_connection(
            (self.host, self.port), resolved_timeout, self.source_address, self._cancel_token)
        self.sock = _AbortableSocket(raw_sock, self._cancel_token, resolved_timeout)
        if self._tunnel_host:
            self._tunnel()
            server_hostname = self._tunnel_host
        else:
            server_hostname = self.host
        wrapped = None
        try:
            wrapped = self._context.wrap_socket(
                raw_sock, server_hostname=server_hostname, do_handshake_on_connect=False)
            _handshake_interruptible(wrapped, resolved_timeout, self._cancel_token)
        except BaseException:
            _close_socket_quietly(wrapped or raw_sock)
            self.sock = None
            raise
        self.sock = _AbortableSocket(wrapped, self._cancel_token, resolved_timeout)


class _AbortableHTTPHandler(urllib.request.HTTPHandler):
    def http_open(self, req):
        token = _active_cancel_token()
        if req.get_method() != "GET" or token is None:
            return super().http_open(req)
        token.raise_if_cancelled()
        return self.do_open(lambda host, **kwargs: _AbortableHTTPConnection(host, cancel_token=token, **kwargs), req)


class _AbortableHTTPSHandler(urllib.request.HTTPSHandler):
    def https_open(self, req):
        token = _active_cancel_token()
        if req.get_method() != "GET" or token is None:
            return super().https_open(req)
        token.raise_if_cancelled()
        return self.do_open(lambda host, **kwargs: _AbortableHTTPSConnection(host, cancel_token=token, **kwargs),
                            req, context=self._context)


class Client:
    def __init__(self, config: Config, state: State, role: str):
        self.config, self.state, self.role = config, state, role
        self.base = getattr(config, role + "_base")
        self.api = getattr(config, role + "_api")
        self.email = getattr(config, role + "_email")
        self.password = getattr(config, role + "_password")
        self.admin_key = config.target_admin_api_key if role == "target" else ""
        self.opener = urllib.request.build_opener(NoRedirect(), _AbortableHTTPHandler(), _AbortableHTTPSHandler())
        access_token = getattr(config, role + "_access_token")
        refresh_token = getattr(config, role + "_refresh_token")
        self._configured_token_digest = _config_token_digest(access_token, refresh_token)
        stored = state.data["sessions"].get(role, {})
        stored_api = stored.get("api_url")
        if role == "upstream":
            matching_api = (stored_api in {self.api, config.upstream_identity_api}
                            or stored.get("identity_api") == config.upstream_identity_api)
        else:
            matching_api = (stored_api in {self.api, config.target_identity_api}
                            or stored.get("identity_api") == config.target_identity_api)
        if not matching_api or stored.get("email") != self.email:
            stored = {}
        if (self._configured_token_digest and "config_token_digest" in stored
                and stored["config_token_digest"] != self._configured_token_digest):
            stored = {}
        self.access_token = stored.get("access_token") or access_token
        self.refresh_token = stored.get("refresh_token") or refresh_token
        self.server_time = datetime.now(timezone.utc)
        self.last_request_at = 0.0
        self.idempotency_key = ""

    def wait_pacing(self) -> None:
        delay = self.config.request_interval - (time.monotonic() - self.last_request_at)
        if delay > 0:
            sleep_interruptible(min(delay, 60))
        check_cancelled()

    def _raw(self, method: str, path: str, payload: Any = None,
             headers: dict[str, str] | None = None, site_path: bool = False) -> Any:
        check_cancelled()
        url = (self.base if site_path else self.api) + path
        request_headers = {"User-Agent": USER_AGENT, "Accept": "application/json",
                           "Accept-Language": "zh-CN"}
        request_headers.update(headers or {})
        if self.idempotency_key and method in {"POST", "PUT"}:
            request_headers["Idempotency-Key"] = self.idempotency_key
        body = None
        if payload is not None:
            body = json.dumps(payload, ensure_ascii=False, allow_nan=False).encode("utf-8")
            request_headers["Content-Type"] = "application/json"
        request = urllib.request.Request(url, data=body, headers=request_headers, method=method)
        self.wait_pacing()
        self.last_request_at = time.monotonic()
        progress_request(self.role, method, path)
        try:
            try:
                with self.opener.open(request, timeout=self.config.timeout) as response:
                    raw = response.read(MAX_BODY_BYTES + 1)
                    if len(raw) > MAX_BODY_BYTES:
                        raise SyncError("接口响应超过 32 MiB")
                    if response.headers.get("Date"):
                        try:
                            self.server_time = parsedate_to_datetime(response.headers["Date"])
                        except (ValueError, TypeError):
                            pass
            except urllib.error.HTTPError as error:
                retry_after = 0.0
                retry_header = error.headers.get("Retry-After", "")
                try:
                    retry_after = max(0, float(retry_header))
                except ValueError:
                    try:
                        retry_after = max(0, (parsedate_to_datetime(retry_header)
                                              - datetime.now(timezone.utc)).total_seconds())
                    except (TypeError, ValueError):
                        pass
                try:
                    data = json.loads(error.read(65536))
                    code = data.get("reason") or data.get("code") or ""
                except (ValueError, AttributeError):
                    code = ""
                except (OSError, http.client.HTTPException):
                    if method == "GET":
                        check_cancelled()
                    code = ""
                finally:
                    error.close()
                raise APIError(error.code, method, path, code, retry_after) from None
            except (OSError, urllib.error.URLError, http.client.HTTPException):
                if method == "GET":
                    check_cancelled()
                raise SyncError(f"{self.role}: {method} {path.split('?')[0]} 连接失败或超时") from None
            except ValueError:
                if method == "GET":
                    check_cancelled()
                raise
        finally:
            progress_request()
        try:
            data = json.loads(raw)
        except (ValueError, UnicodeError):
            raise SyncError(f"{self.role}: {path.split('?')[0]} 未返回 JSON") from None
        if isinstance(data, dict) and "code" in data:
            if data["code"] != 0:
                raise APIError(400, method, path, data.get("reason") or data["code"])
            return data.get("data")
        return data

    def _save_session(self, data: dict[str, Any]) -> None:
        if data.get("requires_2fa"):
            raise SyncError(f"{self.role}: 登录需要二次验证，请导入已登录的 access/refresh token")
        if not data.get("access_token"):
            raise SyncError(f"{self.role}: 登录接口没有返回 access_token")
        self.access_token = data["access_token"]
        self.refresh_token = data.get("refresh_token", self.refresh_token)
        session = {
            "api_url": self.api, "email": self.email, "access_token": self.access_token,
            "refresh_token": self.refresh_token,
            "expires_at": time.time() + float(data.get("expires_in", 0)),
            "config_token_digest": self._configured_token_digest,
        }
        if self.role == "upstream":
            session["identity_api"] = self.config.upstream_identity_api
        else:
            session["identity_api"] = self.config.target_identity_api
        self.state.data["sessions"][self.role] = session
        self.state.save()

    def authenticate(self) -> None:
        if self.refresh_token:
            try:
                self._save_session(self._raw("POST", "/auth/refresh",
                                             {"refresh_token": self.refresh_token}))
                return
            except APIError as error:
                if error.status not in {400, 401, 403}:
                    raise
        if self.email and self.password:
            self._save_session(self._raw("POST", "/auth/login",
                                         {"email": self.email, "password": self.password}))
            return
        raise SyncError(f"{self.role}: 缺少登录凭据或会话已过期")

    def _authorized_request(self, method: str, path: str, payload: Any = None,
                            site_path: bool = False) -> Any:
        if self.admin_key:
            return self._raw(method, path, payload, {"x-api-key": self.admin_key}, site_path)
        if not self.access_token:
            self.authenticate()
        try:
            return self._raw(method, path, payload,
                             {"Authorization": "Bearer " + self.access_token}, site_path)
        except APIError as error:
            if error.status != 401:
                raise
            self.authenticate()
            return self._raw(method, path, payload,
                             {"Authorization": "Bearer " + self.access_token}, site_path)

    def request(self, method: str, path: str, payload: Any = None,
                site_path: bool = False) -> Any:
        if self.role == "upstream" and method == "DELETE" and path.startswith("/keys"):
            raise SyncError("上游 Key 保留策略禁止删除密钥")
        for attempt in range(self.config.rate_limit_retries + 1):
            check_cancelled()
            try:
                return self._authorized_request(method, path, payload, site_path)
            except APIError as error:
                if (error.status != 429 or error.code == "API_KEY_CREATE_RATE_LIMITED"
                        or error.retry_after > 60 or attempt == self.config.rate_limit_retries):
                    raise
                delay = max(1, error.retry_after or 60)
                LOG.info("%s %s %s 已限流，%.0f 秒后重试", self.role, method,
                         path.split("?")[0], delay)
                # Retry only explicit 429 rejections, never ambiguous mutation failures.
                sleep_interruptible(delay)
        raise SyncError("限流重试失败")

    def list_all(self, path: str) -> list[dict[str, Any]]:
        items: list[dict[str, Any]] = []
        seen: set[int] = set()
        for page in range(1, 10001):
            check_cancelled()
            separator = "&" if "?" in path else "?"
            data = self.request("GET", f"{path}{separator}page={page}&page_size=100")
            if isinstance(data, list):
                return data
            if not isinstance(data, dict) or not isinstance(data.get("items"), list):
                raise SyncError(f"{path}: 列表结构无效，取消同步")
            chunk = data["items"]
            for item in chunk:
                if item["id"] in seen:
                    raise SyncError(f"{path}: 分页重复，取消同步")
                seen.add(item["id"])
                items.append(item)
            if "total" in data:
                if len(items) >= data["total"]:
                    return items
                if not chunk:
                    raise SyncError(f"{path}: 分页不完整，取消同步")
            elif len(chunk) < 100:
                return items
        raise SyncError(f"{path}: 分页数量异常")


def parse_time(value: Any) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
    except ValueError:
        return None


@dataclass
class SelectedGroup:
    source: dict[str, Any]
    models: list[str]
    source_rate: float
    local_rate: float
    provider_rank: int = 0
    sync_order: int = 0
    provider_score: float = 0
    prices: dict[str, Any] = field(default_factory=dict)  # model -> hall price (USD per 1M tokens)
    stats: dict[str, float | None] = field(default_factory=dict)  # hall_stats()


@dataclass
class BillingRefresh:
    """Billing fields to write for a route kept as it is."""
    source_rate: float
    local_rate: float
    model_pricing: list[dict[str, Any]] | None  # None: price cards left as they are
    group_fields: dict[str, Any]
    account_fields: dict[str, Any]

    @property
    def changed(self) -> bool:
        return bool(self.group_fields or self.account_fields)


@dataclass
class KeyReuseContext:
    """Safe bounds for reassigning tool-owned upstream keys during a sync or selector run."""
    reserved_group_ids: set[int] = field(default_factory=set)
    reserved_key_ids: set[int] = field(default_factory=set)
    reserved_key_digests: set[str] = field(default_factory=set)
    reclaimable_surplus: dict[int, tuple[dict[str, Any] | None, dict[str, Any] | None, str]] = field(default_factory=dict)
    report: dict[str, Any] | None = None
    allow_surplus_deactivation: bool = False
    local_groups: list[dict[str, Any]] = field(default_factory=list)


# Upstream group fields copied to the local group: capabilities, then billing.
CAPABILITY_FIELDS = ("allow_image_generation", "allow_batch_image_generation", "allow_messages_dispatch", "allow_live")
BILLING_FIELDS = ("long_context_pricing_enabled", "image_count_billing", "image_rate_independent",
                  "video_rate_independent", "batch_image_discount_multiplier", "batch_image_hold_multiplier",
                  "image_price_1k", "image_price_2k", "image_price_4k",
                  "video_price_480p", "video_price_720p", "video_price_1080p")
SCALED_RATE_FIELDS = ("image_rate_multiplier", "video_rate_multiplier")  # multiplied by the resale factor


STATS_PREFIX = "供应商大厅 1h："


def hall_stats(item: dict[str, Any]) -> dict[str, float | None]:
    """Latency, cache hit rate, TPS and success rate as the provider hall shows them; None when not measured."""
    def measured(value: Any, low: float = 0, high: float = math.inf) -> float | None:
        return float(value) if finite(value) and low <= value <= high else None

    cache = item.get("range_cache" if item.get("summary_range") else "runtime_cache_1h") or {}
    latency = measured(item.get("user_latency_ms"))
    return {"latency_ms": latency or None,  # 0 ms means "no requests", not instant
            "cache_hit_rate": measured(cache.get("cache_hit_rate"), 0, 1)
            if cache.get("ready") is True and not cache.get("stale") else None,
            "tps": measured(item.get("summary_tps")),
            "success_rate": measured((item.get("success_rates") or {}).get("1h"), 0, 1)}


def stats_text(stats: dict[str, float | None]) -> str:
    """`延迟 3.2s · 缓存 81% · TPS 38 · 成功率 99%`; empty when the hall measured nothing."""
    if not any(value is not None for value in stats.values()):
        return ""

    def show(key: str, render) -> str:
        return "—" if stats.get(key) is None else render(stats[key])

    percent = lambda value: f"{value * 100:.0f}%"
    return " · ".join((f"延迟 {show('latency_ms', lambda value: f'{value / 1000:.1f}s')}",
                       f"缓存 {show('cache_hit_rate', percent)}", f"TPS {show('tps', lambda value: f'{value:.0f}')}",
                       f"成功率 {show('success_rate', percent)}"))


def with_stats(description: str, stats: dict[str, float | None]) -> str:
    """Append the hall measurements as the description's last line."""
    text = stats_text(stats)
    return f"{description}\n{STATS_PREFIX}{text}" if text else description


def without_stats(description: Any) -> str:
    lines = str(description or "").split("\n")
    return "\n".join(lines[:-1] if lines[-1].startswith(STATS_PREFIX) else lines)


def applicable_rate(group: dict[str, Any], rates: dict[str, Any]) -> Decimal:
    """The user's exclusive rate (0 included) when present, otherwise the group rate."""
    return multiplier(rates[str(group["id"])] if str(group["id"]) in rates else group.get("rate_multiplier"))


def hall_prices(item: dict[str, Any]) -> dict[str, Any]:
    """Model -> hall price (USD per 1M tokens) declared by a provider item."""
    return {entry["model"]: entry.get("price") for entry in item.get("group_models", [])
            if isinstance(entry, dict) and isinstance(entry.get("model"), str)}


def declared_models(item: dict[str, Any] | None) -> set[str]:
    """Models a provider item declares for its upstream group."""
    return {entry["model"] for entry in ((item or {}).get("group_models") or [])
            if isinstance(entry, dict) and isinstance(entry.get("model"), str)}


def retained_models(declared: Any, current: Any, missing_since: Any,
                    now: datetime) -> tuple[list[str], dict[str, str]]:
    """Declared models plus currently routed ones missing from the hall for less than MODEL_RETENTION_SECONDS.

    `current` is what the route allows now and `missing_since` maps a model to when it was first seen
    missing. Returns the models to route and the updated `missing_since` for the caller to store.
    """
    declared = set(declared)
    since_by_model = missing_since if isinstance(missing_since, dict) else {}
    kept: dict[str, str] = {}
    for model in current or []:
        if not isinstance(model, str) or model in declared:
            continue
        since = parse_time(since_by_model.get(model)) or now
        if (now - since).total_seconds() < MODEL_RETENTION_SECONDS:
            kept[model] = since.isoformat()
    return sorted(declared | set(kept)), kept


def retention_note(current: Any, models: list[str], kept: dict[str, str], previous: Any) -> str:
    """Log text when a routed model first goes missing from the hall, or is finally removed."""
    hours = f"{MODEL_RETENTION_SECONDS / 3600:g}"
    newly_missing = set(kept) - set(previous if isinstance(previous, dict) else {})
    removed = {model for model in current or [] if isinstance(model, str)} - set(models)
    notes = []
    if newly_missing:
        notes.append(f"大厅暂未声明 {'、'.join(sorted(newly_missing))}，继续保留（满 {hours} 小时仍未恢复才移出白名单）")
    if removed:
        notes.append(f"{'、'.join(sorted(removed))} 已连续 {hours} 小时未在大厅声明，移出白名单")
    return "；".join(notes)


def healthy_card(card: Any, declared: set[str], item: dict[str, Any], now: datetime) -> bool:
    """A current healthy probe of a declared model, with the same model-card health as /providers."""
    if not isinstance(card, dict):
        return False
    expires = parse_time(card.get("health_expires_at"))
    return (card.get("model") in declared and card.get("health") == "healthy"
            and card.get("probe_state", item.get("probe_state")) == "enabled"
            and expires is not None and expires > now)


def pending_probe_platforms(providers: dict[str, Any], now: datetime, platforms: set[str]) -> list[str]:
    """Platforms whose monitored hall channels are all waiting for fresh probe data.

    Model cards can keep updating while the shared probe snapshot expires, even
    when the hall's outer snapshot has stale=false. Disabled monitoring is not a
    transient refresh, and one expired channel must not delay healthy alternatives.
    """
    monitored: dict[str, list[dict[str, Any]]] = {}
    allowed = platforms & set(providers.get("platform_tabs") or PLATFORMS)
    for item in providers["items"]:
        platform = item.get("platform")
        if (platform in allowed and visible(item) and item.get("detections_enabled") is not False
                and item.get("probe_state") == "enabled"):
            monitored.setdefault(platform, []).append(item)

    def waiting(item):
        expires = parse_time(item.get("probe_expires_at"))
        return item.get("availability_unknown") is True or expires is None or expires <= now

    return sorted(platform for platform, items in monitored.items() if all(waiting(item) for item in items))


def select_usable(groups: list[dict[str, Any]], rates: dict[str, Any],
                  providers: dict[str, Any], config: Config,
                  now: datetime) -> tuple[list[SelectedGroup], dict[int, str]]:
    """A group qualifies when at least one declared model is healthy (unknown is not healthy);
    it then routes all of its declared models."""
    if not isinstance(providers, dict) or not isinstance(providers.get("items"), list):
        raise SyncError("供应商大厅接口结构无效，取消同步")
    if providers.get("stale") is True:
        raise SyncError("供应商大厅返回过期快照，本轮保留现有配置")
    items = providers["items"]
    # Check the full response, before platform/top-N/health filtering or route changes.
    # Do not trust `total`: truncated snapshots can report total=0/1 as well.
    if len(items) < config.providers_min_groups:
        raise ProviderCountError(f"供应商大厅监测渠道数量异常：返回 {len(items)} 个，低于全局最少数量 "
                                 f"{config.providers_min_groups} 个，本轮保留现有配置")
    if providers.get("total", len(items)) != len(items):
        raise SyncError("供应商大厅快照不完整，本轮保留现有配置")
    generated = parse_time(providers.get("generated_at"))
    if generated is None or (now - generated).total_seconds() > 600:
        raise SyncError("供应商大厅快照缺少有效时间或已超过 10 分钟")
    providers_by_id: dict[int, dict[str, Any]] = {}
    for item in items:
        group_id = as_int(str(item.get("group_id", "")), "provider group_id")
        if group_id in providers_by_id:
            raise SyncError("供应商大厅返回重复分组 ID")
        providers_by_id[group_id] = item
    ranks = rank_metadata(providers, now)
    ranked = ranked_items(providers, now, config.sync_platforms)
    groups_by_id = {group["id"]: group for group in groups}
    allowed_ids: set[int] = set()
    platform_counts: dict[str, int] = {}
    for item in ranked:
        group_id, platform = item["group_id"], item["platform"]
        group = groups_by_id.get(group_id)
        declared = declared_models(item)
        expires = parse_time(item.get("probe_expires_at"))
        usable = (group is not None and group.get("platform") == platform and group.get("status") == "active"
                  and (not config.group_ids or group_id in config.group_ids)
                  and item.get("detections_enabled") is not False and item.get("probe_state") == "enabled"
                  and item.get("availability_unknown") is not True
                  and expires is not None and expires > now
                  and any(healthy_card(card, declared, item, now) for card in (item.get("model_cards") or [])))
        if not usable:
            continue
        limit = config.sync_limits[platform]
        if not limit or platform_counts.get(platform, 0) < limit:
            allowed_ids.add(group_id)
            platform_counts[platform] = platform_counts.get(platform, 0) + 1
    selected: list[SelectedGroup] = []
    excluded: dict[int, str] = {}
    seen: set[int] = set()
    for group in groups:
        group_id = as_int(str(group.get("id", "")), "group id")
        if group_id in seen:
            raise SyncError("上游可用分组列表包含重复 ID")
        seen.add(group_id)
        reason = ""
        item = providers_by_id.get(group_id)
        if group.get("platform") not in config.sync_platforms:
            reason = "platform_not_selected"
        elif config.group_ids and group_id not in config.group_ids:
            reason = "group_not_selected"
        elif group.get("status") != "active":
            reason = "upstream_inactive"
        elif item is None:
            reason = "not_in_provider_hall"
        elif not visible(item):
            reason = "not_visible_in_hall"
        elif item.get("platform") != group.get("platform"):
            reason = "platform_mismatch"
        elif item.get("detections_enabled") is False or item.get("probe_state") != "enabled":
            reason = "monitoring_disabled_or_unknown"
        elif item.get("availability_unknown") is True:
            reason = "availability_unknown"
        elif not parse_time(item.get("probe_expires_at")) or parse_time(
                item.get("probe_expires_at")) <= now:
            reason = "probe_expired"
        if reason:
            excluded[group_id] = reason
            continue
        declared = declared_models(item)
        if not any(healthy_card(card, declared, item, now) for card in item.get("model_cards", [])):
            excluded[group_id] = "no_healthy_models"
            continue
        if group_id not in allowed_ids:
            excluded[group_id] = "outside_sync_top_n"
            continue
        # Health only gates the group. Every declared model is routed, because groups apply their
        # own model rules and a single failed probe must not cut users off from a model.
        models = declared
        source_rate = applicable_rate(group, rates)
        selected.append(SelectedGroup(group, sorted(models), float(source_rate),
                                      scaled_rate(source_rate, config.rate_factor), **ranks.get(group_id, {}),
                                      prices=hall_prices(item), stats=hall_stats(item)))
    selected.sort(key=lambda group: group.sync_order)
    return selected, excluded


def group_label(group_id: int, name: Any = None) -> str:
    """Readable log label for an upstream group or local resource: 「S064-Plus-3」#470."""
    return f"「{name}」#{group_id}" if name else f"#{group_id}"


GROUP_RESULTS = {"created": "已新建", "updated": "已更新", "unchanged": "无变化", "enabled": "已启用",
                 "refreshed": "指标已刷新"}
ACCOUNT_RESULTS = {"created": "已新建", "updated": "已更新", "unchanged": "无变化", "rebound": "已重新绑定",
                   "disabled": "未同步"}


def account_is_active(account: dict[str, Any] | None) -> bool:
    return account is not None and (account.get("status") == "active" or account.get("schedulable") is True)


def preferred_upstream_id(group: dict[str, Any] | None) -> int | None:
    match = re.search(r"上游分组 #(\d+)", (group or {}).get("description") or "")
    return int(match[1]) if match else None


def bound_group_ids(account: dict[str, Any]) -> list[int]:
    """Sub2API omits `group_ids`/`groups` entirely when an account has no binding."""
    ids = account.get("group_ids")
    if ids is None and isinstance(account.get("groups"), list):
        ids = [group["id"] for group in account["groups"]]
    return sorted(ids or [])


def route_binding_problem(account: dict[str, Any], local_group: dict[str, Any] | None,
                          mapping: dict[str, Any]) -> str:
    account_id = mapping.get("local_account_id")
    if account_id is not None and account_id != account["id"]:
        return "账号 ID 与原映射不一致"
    if local_group is None:
        if not (account_id == account["id"] and mapping.get("key_digest")):
            return "找不到对应的本地管理分组"
        return ""
    group_id = mapping.get("local_group_id")
    if group_id is not None and group_id != local_group["id"]:
        return "分组 ID 与原映射不一致"
    if local_group["id"] not in bound_group_ids(account):
        return "账号未绑定对应的本地分组"
    return ""


def ensure_account_binding(client: "Client", account: dict[str, Any], local_group_id: int,
                           label: str) -> None:
    """Add the required binding without removing routes used by other groups.

    Some Sub2API versions ignore `group_ids` when creating an account, so an
    account can exist and be enabled while its group still has no account.
    """
    if local_group_id in bound_group_ids(account):
        return
    # Read the latest bindings before adding one, so an old list response cannot discard newer bindings.
    current = client.request("GET", f"/admin/accounts/{account['id']}")
    if not isinstance(current, dict):
        raise SyncError(f"{label}: 无法读取账号 {account['id']} 的当前绑定，本轮更新停止")
    wanted = sorted(set(bound_group_ids(account)) | set(bound_group_ids(current)) | {local_group_id})
    if set(wanted) <= set(bound_group_ids(current)):
        account["group_ids"] = bound_group_ids(current)
        return
    client.request("PUT", f"/admin/accounts/{account['id']}", {"group_ids": wanted})
    confirmed = client.request("GET", f"/admin/accounts/{account['id']}")
    if not isinstance(confirmed, dict) or not set(wanted) <= set(bound_group_ids(confirmed)):
        raise SyncError(f"{label}: 账号 {account['id']} 未能保留现有绑定并绑定到本地分组 {local_group_id}，本轮更新停止")
    account["group_ids"] = bound_group_ids(confirmed)


# Sub2API group price card field -> upstream hall price field (USD per 1M tokens).
HALL_PRICE_FIELDS = {"input_price": "input_per_million", "output_price": "output_per_million",
                     "cache_read_price": "cache_input_per_million", "cache_write_price": "cache_write_per_million"}


def pricing_model_key(model: str) -> str:
    """Sub2API matches price cards case-insensitively and treats '.' as '-' in claude-* names."""
    key = model.strip().lower()
    return key.replace(".", "-") if key.startswith("claude-") else key


def per_token(value: Any) -> float | None:
    if type(value) not in (int, float) or not math.isfinite(value) or value < 0:
        return None
    return float(Decimal(str(value)) / 1_000_000)


def hall_model_pricing(platform: str, models: list[str], prices: dict[str, Any]) -> list[dict[str, Any]]:
    """Group price cards (USD per token) for the routed models; identical prices share one card.

    A model without a complete input/output price keeps the target's built-in price.
    """
    cards: dict[tuple, list[str]] = {}
    seen: set[str] = set()
    for model in models:
        price, key = prices.get(model), pricing_model_key(model)
        if key in seen or not isinstance(price, dict):
            continue
        values = {name: per_token(price.get(source)) for name, source in HALL_PRICE_FIELDS.items()}
        if values["input_price"] is None or values["output_price"] is None:
            continue
        seen.add(key)
        card = tuple(sorted((name, value) for name, value in values.items() if value is not None))
        cards.setdefault(card, []).append(model)
    return [{"platform": platform, "models": sorted(names), "billing_mode": "token", **dict(card)}
            for card, names in sorted(cards.items(), key=lambda item: sorted(item[1]))]


def pricing_signature(entries: Any) -> list:
    """Comparable view of group price cards, ignoring fields the server adds (ids, empty prices)."""
    view = []
    for entry in entries if isinstance(entries, list) else []:
        entry = entry if isinstance(entry, dict) else {}
        prices = tuple((name, None if type(entry.get(name)) not in (int, float) else round(entry[name] * 1e6, 9))
                       for name in sorted(HALL_PRICE_FIELDS))
        view.append((tuple(sorted(pricing_model_key(str(model)) for model in entry.get("models") or [])),
                     entry.get("billing_mode") or "token", prices))
    return sorted(view)


def changed_fields(current: dict[str, Any], desired: dict[str, Any]) -> dict[str, Any]:
    def same(key: str, value: Any) -> bool:
        if key == "model_pricing":
            return pricing_signature(current.get(key)) == pricing_signature(value)
        return current.get(key) == value
    return {key: value for key, value in desired.items() if not same(key, value)}


def stats_only(current: dict[str, Any], patch: dict[str, Any]) -> bool:
    """The patch only refreshes the hall measurements at the end of the description."""
    return (set(patch) == {"description"}
            and without_stats(current.get("description")) == without_stats(patch["description"]))


class Synchronizer:
    def __init__(self, config: Config, state: State):
        self.config, self.state = config, state
        self.upstream = Client(config, state, "upstream")
        self.target = Client(config, state, "target")
        self.source_id = hashlib.sha256(
            (config.upstream_identity_api + "|" + config.upstream_email).encode()).hexdigest()[:12]
        self._ordinary_marker = re.compile(r"\[sub2api-sync:" + re.escape(self.source_id) + r":(\d+)\]")
        self._preferred_marker = re.compile(
            r"\[sub2api-(lowcost|bestsource):" + re.escape(self.source_id) + r":([a-z0-9_-]+)\]")
        self.target_id = config.effective_target_id
        self.new_keys = 0
        self.reused_keys = 0
        self.surplus_deactivated = 0
        self.concurrency_fixed = 0
        self.endpoints_updated = 0
        self.pricing_updated = 0
        self.billing_refreshed = 0  # preserved routes whose rate or prices followed the upstream
        self.models_added = 0  # models newly declared upstream and added to preserved routes
        self.key_creation_blocked = False
        self.keys: list[dict[str, Any]] | None = None
        self.reserved_sync_groups: set[int] = set()

    def marker(self, group_id: int) -> str:
        return f"[sub2api-sync:{self.source_id}:{group_id}]"

    def name(self, group: dict[str, Any]) -> str:
        suffix = f" [{group['id']}]"
        return self.config.prefix + str(group["name"])[:100 - len(self.config.prefix)
                                                      - len(suffix)] + suffix

    def group_payload(self, selected: SelectedGroup, priced: bool = False) -> dict[str, Any]:
        """Local group fields; `priced` means this tool wrote the group's model prices before."""
        group = selected.source
        description = self.marker(group["id"])
        if group.get("description"):
            description += "\n" + str(group["description"])
        desired = {
            "name": self.name(group), "description": with_stats(description, selected.stats),
            "platform": group["platform"],
            "status": "active", "model_allowlist": {"enabled": True, "models": selected.models},
        }
        for key in CAPABILITY_FIELDS:
            if key in group:
                desired[key] = group[key]
        desired.update(self.billing_payload(group, selected.local_rate, selected.models, selected.prices, priced))
        return desired

    def billing_payload(self, source: dict[str, Any], local_rate: float, models: list[str],
                        prices: dict[str, Any] | None, priced: bool) -> dict[str, Any]:
        """Group fields that decide what users pay; `prices=None` leaves the price cards as they are."""
        desired: dict[str, Any] = {"rate_multiplier": local_rate}
        # Preserve the upstream's image/video price definitions. Apply the resale
        # factor to independent media multipliers, not to both prices and multipliers.
        for key in BILLING_FIELDS:
            if key in source:
                desired[key] = source[key]
        for key in SCALED_RATE_FIELDS:
            if key in source:
                desired[key] = scaled_rate(source[key], self.config.rate_factor)
        if source["platform"] in self.config.price_sync_platforms:
            if prices is not None:
                desired["model_pricing"] = hall_model_pricing(source["platform"], models, prices)
        elif priced:
            desired["model_pricing"] = []  # price sync turned off: back to the target's built-in prices
        return desired

    def billing_refresh(self, source: dict[str, Any], rates: dict[str, Any], item: dict[str, Any] | None,
                        group: dict[str, Any], account: dict[str, Any] | None, priced: bool) -> BillingRefresh:
        """Billing changes for a route kept as it is: models, status, credentials and bindings stay untouched.

        Price cards follow the group's current allowlist, i.e. the models users can actually call.
        Without a hall entry there are no prices to compare, so existing cards are kept.
        """
        source_rate = applicable_rate(source, rates)
        local_rate = scaled_rate(source_rate, self.config.rate_factor)
        models = (group.get("model_allowlist") or {}).get("models") or []
        prices = hall_prices(item) if item is not None and models else None
        desired = self.billing_payload(source, local_rate, models, prices, priced)
        account_fields = {} if account is None else changed_fields(account, {"rate_multiplier": float(source_rate)})
        return BillingRefresh(float(source_rate), local_rate, desired.get("model_pricing"),
                              changed_fields(group, desired), account_fields)

    def apply_billing(self, group: dict[str, Any], account: dict[str, Any] | None, refresh: BillingRefresh) -> None:
        if not refresh.changed:
            return
        self.target.wait_pacing()
        with defer_cancellation():
            if refresh.group_fields:
                self.target.request("PUT", f"/admin/groups/{group['id']}", refresh.group_fields)
                group.update(refresh.group_fields)
            if account is not None and refresh.account_fields:
                self.target.request("PUT", f"/admin/accounts/{account['id']}", refresh.account_fields)
                account.update(refresh.account_fields)
        self.pricing_updated += "model_pricing" in refresh.group_fields
        self.billing_refreshed += refresh.changed

    def _read_key_secret(self, key: dict[str, Any]) -> str | None:
        secret = key.get("key")
        if not isinstance(secret, str) or not secret or "*" in secret or "..." in secret:
            key_id = key["id"]
            fetched = self.upstream.request("GET", f"/keys/{key_id}")
            if isinstance(fetched, dict):
                if fetched.get("id", key_id) != key_id:
                    return None
                key.update(fetched)
            secret = key.get("key")
        if isinstance(secret, str) and secret and "*" not in secret and "..." not in secret:
            return secret
        return None

    def _route_key(self, group_id: int, key_id: Any, digest: Any) -> dict[str, Any] | None:
        """The upstream Key a kept route already uses, read without creating or rebinding any Key."""
        if type(key_id) is not int or not isinstance(digest, str):
            return None
        if self.keys is None:
            self.keys = self.upstream.list_all("/keys")
        key = next((item for item in self.keys if item.get("id") == key_id), None)
        if key is None or not self._key_is_usable(key, group_id):
            return None
        secret = self._read_key_secret(key)
        if (secret is None or not self._key_is_usable(key, group_id)
                or hashlib.sha256(secret.encode()).hexdigest() != digest):
            return None
        return key

    def refresh_account_base_url(self, account: dict[str, Any] | None, group_id: int | None,
                                 key_id: Any, digest: Any, label: str, *,
                                 allow_key_name_fallback: bool = False) -> dict[str, Any] | None:
        """Update a forwarding endpoint using a Key confirmed by read-only upstream requests."""
        if (account is None or account.get("type") != "apikey" or self.config.dry_run
                or not self.config.sync_accounts):
            return None
        old_base = (account.get("credentials") or {}).get("base_url")
        if old_base == self.config.upstream_base:
            return None
        key = None
        reason = UNCONFIRMED_ENDPOINT_KEY
        if type(group_id) is int:
            key = self._route_key(group_id, key_id, digest)
            if key is None and allow_key_name_fallback and not digest:
                if self.keys is None:
                    self.keys = self.upstream.list_all("/keys")
                if type(key_id) is int:
                    candidate = next((item for item in self.keys if item.get("id") == key_id), None)
                else:
                    name = self._key_name(group_id)
                    candidates = [item for item in self.keys
                                  if item.get("name") == name and self._key_is_usable(item, group_id)]
                    candidate = candidates[0] if len(candidates) == 1 else None
                    if len(candidates) > 1:
                        reason += "（存在多个可用的同名 Key）"
                if (candidate is not None and self._key_is_usable(candidate, group_id)
                        and self._read_key_secret(candidate) is not None and self._key_is_usable(candidate, group_id)):
                    key = candidate
        if key is None:
            LOG.warning("%s：%s", label, reason)
            return None
        credentials = dict(account.get("credentials") or {})
        credentials.update(base_url=self.config.upstream_base, api_key=key["key"])
        self.target.request("PUT", f"/admin/accounts/{account['id']}", {"credentials": credentials})
        credentials.pop("api_key", None)
        account["credentials"] = credentials
        self.endpoints_updated += 1
        LOG.info("%s：转发账号上游地址 %s → %s", label, old_base or "未设置", self.config.upstream_base)
        return key

    def add_declared_models(self, group_id: int, item: dict[str, Any] | None, group: dict[str, Any] | None,
                            account: dict[str, Any] | None, key_id: Any, digest: Any, label: str) -> list[str]:
        """Add models the channel newly declares to an active route kept as it is; nothing is removed.

        The account is written first, with the Key it already uses, so the group never allows a model
        its account cannot serve. Returns the added models; [] when the Key cannot be confirmed.
        """
        if group is None or group.get("status") != "active" or item is None:
            return []
        allowlist = group.get("model_allowlist") or {}
        current = [model for model in allowlist.get("models") or [] if isinstance(model, str)]
        added = sorted(declared_models(item) - set(current))
        if not added or self.config.dry_run:
            return added
        if self.config.sync_accounts:
            if not account_is_active(account):
                return []
            notes = account.get("notes") or ""
            if len(set(self._ordinary_marker.findall(notes))) + len(set(self._preferred_marker.findall(notes))) > 1:
                LOG.warning("%s：账号包含多个来源标记，暂不补充模型或更新上游地址", label)
                return []
            credentials = dict(account.get("credentials") or {})
            mapping = credentials.get("model_mapping")
            if isinstance(mapping, dict) and mapping:  # an empty mapping already lets every model through
                key = self._route_key(group_id, key_id, digest)
                if key is None:
                    LOG.info("%s：上游新增模型 %s，但无法确认当前使用的 Key，暂不补充", label, "、".join(added))
                    return []
                old_base = credentials.get("base_url")
                credentials.update(base_url=self.config.upstream_base,
                                   api_key=key["key"], model_mapping={**mapping, **{model: model for model in added}})
                self.target.request("PUT", f"/admin/accounts/{account['id']}", {"credentials": credentials})
                if old_base and old_base != self.config.upstream_base:
                    self.endpoints_updated += 1
                credentials.pop("api_key")
                account["credentials"] = credentials
        updated = {"enabled": allowlist.get("enabled", True), "models": sorted(set(current) | set(added))}
        self.target.request("PUT", f"/admin/groups/{group['id']}", {"model_allowlist": updated})
        group["model_allowlist"] = updated
        self.models_added += len(added)
        return added

    def _retain_models(self, selected: list[SelectedGroup], managed_groups: dict[int, dict[str, Any]],
                       report: dict[str, Any]) -> None:
        """Keep models an active route allows while the hall briefly leaves them out of its declaration."""
        now = self.upstream.server_time
        for row, entry in zip(selected, report["groups"]):
            group_id = row.source["id"]
            local = managed_groups.get(group_id)
            current = ((local.get("model_allowlist") or {}).get("models") or []
                       if local is not None and local.get("status") == "active" else [])
            mapping = self.state.data["groups"].get(str(group_id), {})
            previous = mapping.get("model_missing_since")
            models, kept = retained_models(row.models, current, previous, now)
            note = retention_note(current, models, kept, previous)
            if not self.config.dry_run:
                if kept:
                    self.state.data["groups"].setdefault(str(group_id), {})["model_missing_since"] = kept
                else:
                    mapping.pop("model_missing_since", None)
                if note:
                    LOG.info("%s：%s", group_label(group_id, row.source.get("name")), note)
            row.models = entry["models"] = models
        report["usable_models"] = sum(len(row.models) for row in selected)

    def _discover(self, local: list[dict[str, Any]], field_name: str,
                  mapping_name: str) -> dict[int, dict[str, Any]]:
        discovered: dict[int, dict[str, Any]] = {}
        for item in local:
            match = self._ordinary_marker.search(item.get(field_name) or "")
            if match:
                group_id = int(match[1])
                if group_id in discovered:
                    raise SyncError(f"上游分组 {group_id} 存在重复来源标记，请先处理重复数据")
                discovered[group_id] = item
        local_ids = {item["id"]: item for item in local}
        for key, mapping in self.state.data["groups"].items():
            local_id = mapping.get(mapping_name)
            if local_id in local_ids and self.marker(int(key)) not in (
                    local_ids[local_id].get(field_name) or ""):
                raise SyncError(f"本地资源 {local_id} 的来源标记已被修改，本轮停止以免覆盖其他配置")
        return discovered

    @staticmethod
    def _route_is_active(group: dict[str, Any] | None, account: dict[str, Any] | None) -> bool:
        if group is not None and group.get("status") == "active":
            return True
        return account_is_active(account)

    @staticmethod
    def _index_markers(rows: list[dict[str, Any]], field_name: str,
                       pattern: re.Pattern[str]) -> dict[tuple[str, ...], list[dict[str, Any]]]:
        indexed: dict[tuple[str, ...], list[dict[str, Any]]] = {}
        for row in rows:
            for marker in {match.groups() for match in pattern.finditer(row.get(field_name) or "")}:
                indexed.setdefault(marker, []).append(row)
        return indexed

    def _key_name(self, group_id: int) -> str:
        return f"sub2api-sync-{self.target_id}-g{group_id}"

    def _owned_key_ids(self) -> set[int]:
        ids = {mapping["upstream_key_id"] for mapping in self.state.data.get("groups", {}).values()
               if isinstance(mapping, dict) and type(mapping.get("upstream_key_id")) is int}
        for state_key, mapping in self.state.data.items():
            if state_key.split(":", 1)[0] in {"low_cost", "best_source"} and isinstance(mapping, dict):
                ids.update(key_id for key_id in (mapping.get("keys") or {}).values() if type(key_id) is int)
        return ids

    def _key_is_owned(self, key: dict[str, Any], owned_ids: set[int]) -> bool:
        name = key.get("name") or ""
        return key.get("id") in owned_ids or name.startswith(f"sub2api-sync-{self.target_id}-g")

    def _discover_foreign_key_prefixes(self, managed_groups: dict[int, dict[str, Any]]) -> list[dict[str, Any]]:
        """Detect tool-managed upstream Keys created under a different local target_id prefix."""
        if not self.keys:
            return []
        pattern = re.compile(r"^sub2api-sync-([0-9a-f]{12})-g(\d+)$")
        grouped: dict[str, dict[str, Any]] = {}
        for item in self.keys:
            match = pattern.match(item.get("name") or "")
            if not match:
                continue
            prefix = match[1]
            if prefix == self.target_id:
                continue
            bucket = grouped.setdefault(prefix, {"keys": 0, "matched_ids": set()})
            bucket["keys"] += 1
            gid = item.get("group_id")
            if type(gid) is int and gid in managed_groups:
                bucket["matched_ids"].add(gid)
        if not grouped:
            return []
        scheme_hints: dict[str, str] = {}
        for candidate_url in {self.config.target_base, self.config.effective_target_identity_base}:
            if candidate_url.startswith("http://"):
                flipped = "https://" + candidate_url[len("http://"):]
            elif candidate_url.startswith("https://"):
                flipped = "http://" + candidate_url[len("https://"):]
            else:
                continue
            try:
                norm_base, norm_api = normalize_base(flipped, "TARGET_IDENTITY_BASE_URL")
            except SyncError:
                continue
            scheme_hints[hashlib.sha256(norm_api.encode()).hexdigest()[:12]] = norm_base
        results = []
        for prefix, bucket in grouped.items():
            entry: dict[str, Any] = {
                "target_id": prefix,
                "keys": bucket["keys"],
                "matched_groups": len(bucket["matched_ids"]),
            }
            if prefix in scheme_hints:
                entry["suggested_identity_base"] = scheme_hints[prefix]
            results.append(entry)
        results.sort(
            key=lambda row: (bool(row.get("suggested_identity_base")), row["matched_groups"], row["keys"], row["target_id"]),
            reverse=True,
        )
        return results

    def _key_is_usable(self, key: dict[str, Any], group_id: int) -> bool:
        expires = parse_time(key.get("expires_at"))
        return (key.get("group_id") == group_id and key.get("status") == "active"
                and (expires is None or expires > self.upstream.server_time)
                and (not key.get("quota") or key.get("quota_used", 0) < key["quota"])
                and not key.get("ip_whitelist") and not key.get("ip_blacklist"))

    def _key_can_be_reassigned(self, key: dict[str, Any]) -> bool:
        """Inactive keys can be revived; expired, spent, or IP-bound keys cannot serve a route."""
        expires = parse_time(key.get("expires_at"))
        return (key.get("status") in {"active", "inactive"}
                and (expires is None or expires > self.upstream.server_time)
                and (not key.get("quota") or key.get("quota_used", 0) < key["quota"])
                and not key.get("ip_whitelist") and not key.get("ip_blacklist"))

    def _rebind_key(self, target_key: dict[str, Any], group_id: int, name: str) -> dict[str, Any]:
        previous_key = target_key.get("key")
        updated = self.upstream.request("PUT", f"/keys/{target_key['id']}",
                                        {"name": name, "group_id": group_id, "status": "active"})
        confirmed = self.upstream.request("GET", f"/keys/{target_key['id']}")
        if not isinstance(confirmed, dict):
            raise SyncError(f"上游分组 {group_id}: 更新 Key #{target_key['id']} 后无法读取密钥状态")
        if confirmed.get("group_id") != group_id or confirmed.get("status") != "active":
            raise SyncError(
                f"上游分组 {group_id}: 上游未完成 Key #{target_key['id']} 的分组或状态更新"
                f"（当前分组={confirmed.get('group_id')}，状态={confirmed.get('status')}）")
        if isinstance(updated, dict):
            target_key.update(updated)
        target_key.update(confirmed)
        if (not isinstance(target_key.get("key"), str) or not target_key["key"]
                or "*" in target_key["key"] or "..." in target_key["key"]):
            if (isinstance(previous_key, str) and previous_key
                    and "*" not in previous_key and "..." not in previous_key):
                target_key["key"] = previous_key
        if (not isinstance(target_key.get("key"), str) or not target_key["key"]
                or "*" in target_key["key"] or "..." in target_key["key"]):
            raise SyncError(f"上游分组 {group_id}: 复用 Key 后无法取得完整 API Key")
        return target_key

    @staticmethod
    def _account_serves_other_active_group(account: dict[str, Any] | None, group: dict[str, Any] | None,
                                           active_local_group_ids: set[int]) -> bool:
        if account is None:
            return False
        own_ids = {group["id"]} if group is not None and "id" in group else set()
        return bool((set(bound_group_ids(account)) - own_ids) & active_local_group_ids)

    def build_key_reuse_context(self, local_groups: list[dict[str, Any]], local_accounts: list[dict[str, Any]],
                                *, selected_ids: set[int] = frozenset(),
                                managed_groups: dict[int, dict[str, Any]] | None = None,
                                managed_accounts: dict[int, dict[str, Any]] | None = None,
                                extra_reserved_group_ids: set[int] = frozenset(),
                                extra_reserved_key_ids: set[int] = frozenset(),
                                surplus_platforms: set[str] = frozenset(),
                                excluded: dict[int, str] | None = None,
                                report: dict[str, Any] | None = None,
                                allow_surplus_deactivation: bool = False) -> KeyReuseContext:
        if managed_groups is None:
            managed_groups = self._discover(local_groups, "description", "local_group_id")
        if managed_accounts is None:
            managed_accounts = self._discover(local_accounts, "notes", "local_account_id") if local_accounts else {}
        reserved_group_ids: set[int] = set(selected_ids) | set(extra_reserved_group_ids)
        reserved_key_ids: set[int] = {key_id for key_id in extra_reserved_key_ids if type(key_id) is int}
        # Reserve every active preferred route (including paused/removed rules still routing on target).
        preferred_groups = self._index_markers(local_groups, "description", self._preferred_marker)
        preferred_accounts = self._index_markers(local_accounts, "notes", self._preferred_marker)
        for marker, rows in preferred_groups.items():
            has_active_account = any(account_is_active(row) for row in preferred_accounts.get(marker, ()))
            for group in rows:
                if (has_active_account or self._route_is_active(group, None)) and (
                        group_id := preferred_upstream_id(group)) is not None:
                    reserved_group_ids.add(group_id)
        groups_by_local_id = {row["id"]: row for row in local_groups if "id" in row}
        accounts_by_local_id = {row["id"]: row for row in local_accounts if "id" in row}
        for state_key, mapping in self.state.data.items():
            strategy, *rest = state_key.split(":", 1)
            if strategy not in {"low_cost", "best_source"} or not isinstance(mapping, dict):
                continue
            tag = "lowcost" if strategy == "low_cost" else "bestsource"
            platform = rest[0] if rest else "openai"
            local_groups_for_rule = list(preferred_groups.get((tag, platform), ()))
            local_accounts_for_rule = list(preferred_accounts.get((tag, platform), ()))
            if group := groups_by_local_id.get(mapping.get("local_group_id")):
                local_groups_for_rule.append(group)
            if account := accounts_by_local_id.get(mapping.get("local_account_id")):
                local_accounts_for_rule.append(account)
            if local_groups_for_rule or local_accounts_for_rule:
                active = (any(self._route_is_active(group, None) for group in local_groups_for_rule)
                          or any(account_is_active(account) for account in local_accounts_for_rule))
            else:
                active = mapping.get("status") == "active"
            uid = mapping.get("upstream_id")
            if active and type(uid) is int:
                reserved_group_ids.add(uid)
                key_id = (mapping.get("keys") or {}).get(str(uid))
                if type(key_id) is int:
                    reserved_key_ids.add(key_id)
        # Classify ordinary managed routes: active non-surplus routes are reserved; active surplus routes
        # (and inactive managed groups whose active forwarding account is bound exclusively to that inactive group)
        # can only be reclaimed after deactivating their local group/account first. Accounts still bound to any
        # other active local group are always preserved and never reclaimed.
        active_local_group_ids = {row["id"] for row in local_groups
                                  if row.get("status") == "active" and "id" in row}
        reclaimable_surplus: dict[int, tuple[dict[str, Any] | None, dict[str, Any] | None, str]] = {}
        for group_id in set(managed_groups) | set(managed_accounts):
            if group_id in reserved_group_ids:
                continue
            group = managed_groups.get(group_id)
            account = managed_accounts.get(group_id)
            if not self._route_is_active(group, account):
                continue
            if self._account_serves_other_active_group(account, group, active_local_group_ids):
                reserved_group_ids.add(group_id)
                continue
            platform = (group or account or {}).get("platform")
            inactive_group_orphaned_account = (
                group is not None and group.get("status") != "active"
                and account_is_active(account)
                and set(bound_group_ids(account)) == {group["id"]}
            )
            if platform in surplus_platforms:
                reclaimable_surplus[group_id] = (
                    group, account, (excluded or {}).get(group_id, "no_longer_accessible"))
            elif inactive_group_orphaned_account:
                reclaimable_surplus[group_id] = (
                    group, account, (excluded or {}).get(group_id, "inactive_group"))
            else:
                reserved_group_ids.add(group_id)
        reserved_key_digests: set[str] = set()
        for group_id in reserved_group_ids:
            group_mapping = self.state.data.get("groups", {}).get(str(group_id), {})
            key_id = group_mapping.get("upstream_key_id")
            if type(key_id) is int:
                reserved_key_ids.add(key_id)
            digest = group_mapping.get("key_digest")
            if isinstance(digest, str) and digest:
                reserved_key_digests.add(digest)
            for state_key, mapping in self.state.data.items():
                if state_key.split(":", 1)[0] in {"low_cost", "best_source"} and isinstance(mapping, dict):
                    pref_key_id = (mapping.get("keys") or {}).get(str(group_id))
                    if type(pref_key_id) is int:
                        reserved_key_ids.add(pref_key_id)
                    pref_digest = mapping.get("key_digest")
                    if mapping.get("upstream_id") == group_id and isinstance(pref_digest, str) and pref_digest:
                        reserved_key_digests.add(pref_digest)
        return KeyReuseContext(reserved_group_ids=reserved_group_ids, reserved_key_ids=reserved_key_ids,
                               reserved_key_digests=reserved_key_digests,
                               reclaimable_surplus=reclaimable_surplus, report=report,
                               allow_surplus_deactivation=allow_surplus_deactivation,
                               local_groups=local_groups)

    def _get_key(self, group_id: int, *, reuse_context: KeyReuseContext | None = None) -> dict[str, Any] | None:
        if self.keys is None:
            self.keys = self.upstream.list_all("/keys")
        name = self._key_name(group_id)
        mapped_id = self.state.data["groups"].get(str(group_id), {}).get("upstream_key_id")
        # Keys retained by preferred groups: `low_cost:openai`, `best_source:deepseek`, … (or a pre-rule `low_cost`).
        for state_key, stable in self.state.data.items():
            if state_key.split(":", 1)[0] in {"low_cost", "best_source"} and isinstance(stable, dict):
                mapped_id = mapped_id or stable.get("keys", {}).get(str(group_id))
        matches = [key for key in self.keys if (key.get("id") == mapped_id or key.get("name") == name)
                   and key.get("group_id") == group_id]
        candidates = [key for key in matches if self._key_is_usable(key, group_id)]
        if candidates:
            key = min(candidates, key=lambda item: (item["id"] != mapped_id, item["id"]))
            if not key.get("key") or "*" in key["key"] or "..." in key["key"]:
                fetched = self.upstream.request("GET", f"/keys/{key['id']}")
                if isinstance(fetched, dict):
                    key.update(fetched)
        elif (reusable_match := next((key for key in matches if self._key_can_be_reassigned(key)), None)):
            key = self._rebind_key(reusable_match, group_id, name)
            self.reused_keys += 1
        elif (reuse_context is not None and (key := self._reuse_key(group_id, name, reuse_context)) is not None):
            pass
        elif (self.config.auto_create_keys and not self.key_creation_blocked
              and self.new_keys < self.config.max_new_keys):
            key = self.upstream.request("POST", "/keys", {"name": name, "group_id": group_id})
            self.keys.append(key)
            self.new_keys += 1
        else:
            return None
        if (not isinstance(key.get("key"), str) or not key["key"]
                or "*" in key["key"] or "..." in key["key"]):
            raise SyncError(f"上游分组 {group_id}: 无法取得完整 API Key")
        if reuse_context is not None:
            reuse_context.reserved_group_ids.add(group_id)
            if type(key.get("id")) is int:
                reuse_context.reserved_key_ids.add(key["id"])
        return key

    def _can_deactivate_account_live(self, account: dict[str, Any] | None, group: dict[str, Any] | None,
                                     local_groups: list[dict[str, Any]], *,
                                     orphan_inactive_group: bool = False) -> bool:
        """Re-check live target bindings and group statuses right before disabling an active account."""
        if not account_is_active(account):
            return True
        own_ids = {group["id"]} if group is not None and "id" in group else set()
        groups_by_id = {row["id"]: row for row in local_groups if "id" in row}
        if not self.config.dry_run:
            if orphan_inactive_group:
                if group is None or "id" not in group:
                    return False
                live_group = self.target.request("GET", f"/admin/groups/{group['id']}")
                if not isinstance(live_group, dict):
                    return False
                group["status"] = live_group.get("status", group.get("status"))
                if live_group.get("status") == "active":
                    return False
            if "id" not in account:
                return False
            live_account = self.target.request("GET", f"/admin/accounts/{account['id']}")
            if not isinstance(live_account, dict):
                return False
            account["group_ids"] = bound_group_ids(live_account)
            if "status" in live_account:
                account["status"] = live_account["status"]
            if "schedulable" in live_account:
                account["schedulable"] = live_account["schedulable"]
            if not account_is_active(account):
                return True
        bound = set(bound_group_ids(account))
        if orphan_inactive_group and bound != own_ids:
            return False
        for other_id in sorted(bound - own_ids):
            other_group = groups_by_id.get(other_id)
            if other_group is not None and other_group.get("status") == "active":
                return False
            if not self.config.dry_run:
                live_other = self.target.request("GET", f"/admin/groups/{other_id}")
                if not isinstance(live_other, dict):
                    return False
                if other_group is not None and "status" in live_other:
                    other_group["status"] = live_other["status"]
                if live_other.get("status") == "active":
                    return False
        return True

    def _reuse_key(self, group_id: int, name: str, context: KeyReuseContext) -> dict[str, Any] | None:
        """Rebind a tool-owned upstream key not used by any active or selected route.

        Tier 1 (already-inactive / orphaned keys) is always consumed first so no live route
        is disturbed before replacements are ready. Tier 2 (active surplus routes on capped
        platforms) is only touched after deactivating those local routes first.
        """
        if self.keys is None:
            return None
        owned_ids = self._owned_key_ids()
        key_to_groups: dict[int, set[int]] = {}
        for old_id, mapping in self.state.data.get("groups", {}).items():
            if isinstance(mapping, dict) and type(mapping.get("upstream_key_id")) is int:
                key_to_groups.setdefault(mapping["upstream_key_id"], set()).add(int(old_id))
        for item in self.keys:
            item_id, item_gid = item.get("id"), item.get("group_id")
            if type(item_id) is int and type(item_gid) is int and self._key_is_owned(item, owned_ids):
                key_to_groups.setdefault(item_id, set()).add(item_gid)
        tier1_idle: list[dict[str, Any]] = []
        tier2_surplus: list[tuple[dict[str, Any], list[int]]] = []
        for item in self.keys:
            item_id = item.get("id")
            if (item_id in context.reserved_key_ids
                    or not self._key_is_owned(item, owned_ids)
                    or not self._key_can_be_reassigned(item)):
                continue
            secret = item.get("key")
            if (context.reserved_key_digests and isinstance(secret, str) and secret
                    and "*" not in secret and "..." not in secret
                    and hashlib.sha256(secret.encode()).hexdigest() in context.reserved_key_digests):
                continue
            linked = key_to_groups.get(item_id, set())
            if linked & context.reserved_group_ids:
                continue
            surplus_links = sorted(linked & set(context.reclaimable_surplus))
            if not surplus_links:
                tier1_idle.append(item)
            elif context.allow_surplus_deactivation:
                tier2_surplus.append((item, surplus_links))
        key: dict[str, Any] | None = None
        if tier1_idle:
            key = min(tier1_idle, key=lambda item: (item.get("status") != "inactive", item["id"]))
        elif tier2_surplus and context.report is not None:
            for candidate, surplus_links in sorted(
                    tier2_surplus, key=lambda pair: (pair[0].get("status") != "inactive", pair[0]["id"])):
                safe_to_reclaim = True
                for old_gid in surplus_links:
                    old_group, old_account, _ = context.reclaimable_surplus[old_gid]
                    orphan = old_group is not None and old_group.get("status") != "active"
                    try:
                        if not self._can_deactivate_account_live(
                                old_account, old_group, context.local_groups, orphan_inactive_group=orphan):
                            safe_to_reclaim = False
                            break
                    except SyncError as error:
                        LOG.warning("回收闲置 Key #%s 前校验账号绑定失败，跳过该候选：%s", candidate["id"], error)
                        safe_to_reclaim = False
                        break
                if not safe_to_reclaim:
                    continue
                deactivated_all = True
                for old_gid in surplus_links:
                    old_group, old_account, old_reason = context.reclaimable_surplus[old_gid]
                    if not self._deactivate_route(old_gid, old_group, old_account,
                                                  reason=old_reason, report=context.report):
                        deactivated_all = False
                        break
                if deactivated_all:
                    for old_gid in surplus_links:
                        context.reclaimable_surplus.pop(old_gid, None)
                    key = candidate
                    break
        if key is None:
            return None
        previous_group_id = key.get("group_id")
        key = self._rebind_key(key, group_id, name)
        for old_id, mapping in self.state.data.get("groups", {}).items():
            if old_id != str(group_id) and isinstance(mapping, dict) and mapping.get("upstream_key_id") == key["id"]:
                mapping.pop("upstream_key_id", None)
                mapping.pop("key_digest", None)
        for state_key, mapping in self.state.data.items():
            if state_key.split(":", 1)[0] in {"low_cost", "best_source"} and isinstance(mapping, dict):
                mapping["keys"] = {source: key_id for source, key_id in (mapping.get("keys") or {}).items()
                                   if key_id != key["id"]}
        self.state.save()
        context.reserved_group_ids.add(group_id)
        context.reserved_key_ids.add(key["id"])
        self.reused_keys += 1
        LOG.info("复用闲置上游 Key #%s：分组 %s → %s", key["id"], previous_group_id, group_id)
        return key

    def _surplus_platforms(self, selected: list[SelectedGroup], excluded: dict[int, str],
                           source_by_id: dict[int, dict[str, Any]], *,
                           ready_ids: set[int] | None = None) -> set[str]:
        if not any(self.config.sync_limits.values()) or self.config.group_ids:
            return set()
        selected_by_platform: dict[str, set[int]] = {}
        for group in selected:
            selected_by_platform.setdefault(group.source["platform"], set()).add(group.source["id"])
        eligible: set[str] = set()
        for platform, limit in self.config.sync_limits.items():
            platform_selected = selected_by_platform.get(platform, set())
            if not limit or not platform_selected:
                continue
            if ready_ids is not None and not platform_selected <= ready_ids:
                continue
            if len(platform_selected) < limit and any(
                    reason in PROBE_REFRESH_REASONS and source_by_id.get(gid, {}).get("platform") == platform
                    for gid, reason in excluded.items()):
                continue
            eligible.add(platform)
        return eligible

    def _deactivate_route(self, group_id: int, group: dict[str, Any] | None,
                          account: dict[str, Any] | None, *, reason: str,
                          report: dict[str, Any], preserve_account: bool = False) -> bool:
        group_active = group is not None and group.get("status") == "active"
        account_active = not preserve_account and account_is_active(account)
        if not group_active and not account_active:
            return True
        if self.config.dry_run:
            report["actions"].append({"upstream_id": group_id, "action": "deactivate_surplus", "reason": reason})
            return True
        name = group.get("name") if group else (account.get("name") if account else None)
        self.target.wait_pacing()
        try:
            with defer_cancellation():
                if group_active:
                    self.target.request("PUT", f"/admin/groups/{group['id']}", {"status": "inactive"})
                    group["status"] = "inactive"
                if account_active:
                    if account.get("status") != "inactive":
                        self.target.request("PUT", f"/admin/accounts/{account['id']}", {"status": "inactive"})
                    if account.get("schedulable") is not False:
                        self.target.request("POST", f"/admin/accounts/{account['id']}/schedulable",
                                            {"schedulable": False})
                    account.update(status="inactive", schedulable=False)
        except SyncError as error:
            report["errors"].append({"upstream_id": group_id, "name": name,
                                     "error": f"超出数量上限的旧分组停用失败：{error}"})
            LOG.error("%s：超出数量上限的旧分组停用失败：%s", group_label(group_id, name), error)
            return False
        mapping = self.state.data["groups"].setdefault(str(group_id), {})
        mapping.update(last_status="inactive", last_reason=reason)
        self.state.save()
        report["actions"].append({"upstream_id": group_id, "action": "deactivated_surplus", "reason": reason})
        self.surplus_deactivated += 1
        if group_active:
            LOG.info("%s：超出平台同步上限，已停用本地分组与转发账号（%s）", group_label(group_id, name), reason)
        else:
            LOG.info("%s：本地分组已停用，回收闲置 Key 前已停用对应转发账号（%s）", group_label(group_id, name), reason)
        return True

    def _deactivate_surplus_groups(self, selected: list[SelectedGroup], ready_ids: set[int],
                                   excluded: dict[int, str], source_by_id: dict[int, dict[str, Any]],
                                   managed_groups: dict[int, dict[str, Any]],
                                   managed_accounts: dict[int, dict[str, Any]], report: dict[str, Any],
                                   local_groups: list[dict[str, Any]] = ()) -> None:
        """Retire old managed routes on capped platforms once all selected replacements are ready."""
        platforms = self._surplus_platforms(selected, excluded, source_by_id, ready_ids=ready_ids)
        if not platforms:
            return
        selected_ids = {group.source["id"] for group in selected}
        for group_id in sorted(set(managed_groups) | set(managed_accounts)):
            check_cancelled()
            if group_id in selected_ids:
                continue
            group, account = managed_groups.get(group_id), managed_accounts.get(group_id)
            platform = (group or account or {}).get("platform")
            if platform not in platforms:
                continue
            reason = excluded.get(group_id, "no_longer_accessible")
            try:
                can_disable_account = self._can_deactivate_account_live(account, group, list(local_groups))
            except SyncError as error:
                name = group.get("name") if group else (account.get("name") if account else None)
                report["errors"].append({"upstream_id": group_id, "name": name,
                                         "error": f"停用前校验账号绑定失败，保留转发账号：{error}"})
                LOG.warning("%s：停用前校验账号绑定失败，保留转发账号：%s", group_label(group_id, name), error)
                can_disable_account = False
            self._deactivate_route(group_id, group, account, reason=reason, report=report,
                                   preserve_account=not can_disable_account)

    def _enforce_concurrency(self, accounts: list[dict[str, Any]], report: dict[str, Any]) -> None:
        """Final pass: every account this tool owns, disabled ones included, uses the configured concurrency."""
        owned = re.compile(r"\[sub2api-(?:sync|lowcost|bestsource):" + re.escape(self.source_id) + r":")
        wanted = self.config.concurrency
        for account in accounts:
            check_cancelled()
            current = account.get("concurrency")
            if current == wanted or not owned.search(account.get("notes") or ""):
                continue
            try:
                self.target.request("PUT", f"/admin/accounts/{account['id']}", {"concurrency": wanted})
            except SyncError as error:
                report["errors"].append({"account_id": account["id"], "error":
                                         f"账号 {group_label(account['id'], account.get('name'))} 并发修正失败：{error}"})
                continue
            account["concurrency"] = wanted
            self.concurrency_fixed += 1
            report["actions"].append({"action": "concurrency", "account_id": account["id"],
                                      "from": current, "to": wanted})
            LOG.info("账号 %s 并发 %s → %d", group_label(account["id"], account.get("name")), current, wanted)

    def _enforce_upstream_base(self, local_groups: list[dict[str, Any]], accounts: list[dict[str, Any]],
                               report: dict[str, Any]) -> None:
        ordinary_groups = self._index_markers(local_groups, "description", self._ordinary_marker)
        ordinary_accounts = self._index_markers(accounts, "notes", self._ordinary_marker)
        preferred_groups = self._index_markers(local_groups, "description", self._preferred_marker)
        preferred_accounts = self._index_markers(accounts, "notes", self._preferred_marker)
        groups_by_id = {group["id"]: group for group in local_groups}
        changed = False
        for account in accounts:
            check_cancelled()
            old_base = (account.get("credentials") or {}).get("base_url")
            if (not account_is_active(account) or account.get("type") != "apikey"
                    or old_base == self.config.upstream_base):
                continue
            notes = account.get("notes") or ""
            ordinary = self._ordinary_marker.search(notes)
            if ordinary:
                group_id = int(ordinary[1])
                if self.config.group_ids and group_id not in self.config.group_ids:
                    continue
                marker = ordinary.groups()
                group_matches = ordinary_groups.get(marker, ())
                account_matches = ordinary_accounts.get(marker, ())
                mappings = self.state.data["groups"]
                mapping_id = str(group_id)
                mapping = mappings.get(mapping_id, {})
                local_group = group_matches[0] if group_matches else groups_by_id.get(mapping.get("local_group_id"))
                key_id = mapping.get("upstream_key_id")
            elif preferred := self._preferred_marker.search(notes):
                marker = preferred.groups()
                tag, platform = marker
                group_matches = preferred_groups.get(marker, ())
                account_matches = preferred_accounts.get(marker, ())
                local_group = group_matches[0] if group_matches else None
                strategy = "low_cost" if tag == "lowcost" else "best_source"
                mappings = self.state.data
                mapping_id = f"{strategy}:{platform}"
                if mapping_id not in mappings and platform == "openai" and strategy in mappings:
                    mapping_id = strategy
                mapping = mappings.get(mapping_id, {})
                group_id = mapping.get("upstream_id")
                if type(group_id) is not int:
                    group_id = preferred_upstream_id(local_group)
                key_id = (mapping.get("keys") or {}).get(str(group_id))
            else:
                continue
            account_id = account["id"]
            label = f"账号 {group_label(account_id, account.get('name'))}"
            if len(group_matches) > 1 or len(account_matches) > 1:
                problem = "存在重复来源标记"
            elif len(set(self._ordinary_marker.findall(notes))) + len(set(self._preferred_marker.findall(notes))) > 1:
                problem = "账号包含多个来源标记"
            elif mapping.get("key_uncertain"):
                problem = "账号上次凭据更新结果未确认"
            elif not ordinary and local_group is None and type(group_id) is not int:
                problem = "找不到优选分组及已记录的上游分组"
            else:
                problem = route_binding_problem(account, local_group, mapping)
            if problem:
                warning = f"{label}：{problem}，暂未更新转发账号上游地址"
                LOG.warning("%s", warning)
                report["warnings"].append({"account_id": account_id, "warning": warning})
                continue
            digest = mapping.get("key_digest")
            try:
                key = self.refresh_account_base_url(account, group_id, key_id, digest, label,
                                                    allow_key_name_fallback=not digest)
            except SyncError as error:
                message = f"{label} 上游地址更新失败：{error}"
                report["errors"].append({"account_id": account_id, "error": message})
                LOG.error("%s", message)
                if isinstance(error, APIError) and error.status in {401, 403, 429}:
                    break
                continue
            if key is None:
                report["warnings"].append({"account_id": account_id, "warning": f"{label}：{UNCONFIRMED_ENDPOINT_KEY}"})
                continue
            report["actions"].append({"action": "update_upstream_base", "account_id": account_id,
                                      "from": old_base, "to": self.config.upstream_base})
            if not digest:
                mapping = mappings.setdefault(mapping_id, {})
                mapping["key_digest"] = hashlib.sha256(key["key"].encode()).hexdigest()
                mapping.setdefault("local_account_id", account_id)
                if ordinary:
                    mapping["upstream_key_id"] = key["id"]
                else:
                    mapping.setdefault("keys", {})[str(group_id)] = key["id"]
                    mapping["upstream_id"] = group_id
                    if local_group is not None:
                        mapping.setdefault("local_group_id", local_group["id"])
                changed = True
        if changed:
            self.state.save()

    def _audit_bindings(self, local_groups: list[dict[str, Any]], accounts: list[dict[str, Any]],
                        report: dict[str, Any]) -> None:
        """Report missing usable bindings without changing any group's routing status."""
        covered = {group_id for account in accounts
                   if account.get("status") == "active" and account.get("schedulable") is not False
                   for group_id in bound_group_ids(account)}
        changed = False
        for upstream_id, group in sorted(self._discover(local_groups, "description", "local_group_id").items()):
            if group.get("status") != "active" or group["id"] in covered:
                continue
            mapping = self.state.data["groups"].setdefault(str(upstream_id), {})
            mapping.update({"last_status": group["status"], "last_reason": "no_bound_account"})
            changed = True
            report["actions"].append({"upstream_id": upstream_id, "action": "preserve", "reason": "no_bound_account"})
            message = f"本地分组 {group_label(group['id'], group.get('name'))} 未发现可用的绑定账号，保留现有状态，等待后续修复"
            report["errors"].append({"upstream_id": upstream_id, "name": group.get("name"), "error": message})
            LOG.warning("%s", message)
        if changed:
            self.state.save()

    def _refresh_preserved(self, group_ids: list[int], managed_groups: dict[int, dict[str, Any]],
                           managed_accounts: dict[int, dict[str, Any]], groups: list[dict[str, Any]],
                           rates: dict[str, Any], providers: dict[str, Any], report: dict[str, Any],
                           retiring_platforms: set[str] = frozenset()) -> None:
        """Routes kept outside this round's update gain newly declared models and bill at current upstream prices.

        Models are only added, never removed; routes on `retiring_platforms` are about to be retired this round.
        """
        sources = {group["id"]: group for group in groups}
        items = {as_int(str(item.get("group_id", "")), "provider group_id"): item for item in providers["items"]}
        targets = [group_id for group_id in group_ids if group_id in managed_groups and group_id in sources]
        if targets:
            progress(f"检查 {len(targets)} 个保留分组的模型、倍率与价格")
        for group_id in targets:
            check_cancelled()
            group, source = managed_groups[group_id], sources[group_id]
            account = managed_accounts.get(group_id)
            label = group_label(group_id, source.get("name"))
            mapping = self.state.data["groups"].get(str(group_id), {})
            priced = mapping.get("model_pricing_synced", False)
            try:
                if source.get("platform") != group.get("platform"):
                    raise SyncError(f"上游分组 {group_id}: 平台发生变化，请人工确认映射")
                item = items.get(group_id)
                added = []
                moving = (account is not None and (account.get("credentials") or {}).get("base_url")
                          != self.config.upstream_base)
                if (item is not None and item.get("platform") == group.get("platform")
                        and group.get("platform") not in retiring_platforms
                        and (not moving or not route_binding_problem(account, group, mapping))):
                    added = self.add_declared_models(group_id, item, group, account, mapping.get("upstream_key_id"),
                                                     mapping.get("key_digest"), label)
                if added:
                    report["actions"].append({"upstream_id": group_id, "action": "add_models", "models": added})
                # Prices follow the allowlist, so they are worked out after any added models.
                refresh = self.billing_refresh(source, rates, item, group, account, priced)
                if refresh.changed:
                    report["actions"].append({"upstream_id": group_id, "action": "refresh_billing",
                                              "group_fields": sorted(refresh.group_fields),
                                              "account_fields": sorted(refresh.account_fields)})
                if self.config.dry_run or not (added or refresh.changed):
                    continue
                previous_rate = group.get("rate_multiplier")
                if refresh.changed:
                    self.apply_billing(group, account, refresh)
            except SyncError as error:
                report["errors"].append({"upstream_id": group_id, "name": source.get("name"),
                                         "error": f"保留分组的模型或计费刷新失败：{error}"})
                LOG.error("%s：保留分组的模型或计费刷新失败：%s", label, error)
                if isinstance(error, APIError) and error.status in {401, 403, 429}:
                    break
                continue
            mapping = self.state.data["groups"].setdefault(str(group_id), {})
            if added:
                mapping["models"] = group["model_allowlist"]["models"]
                LOG.info("%s：保留现有路由，上游新增模型 %s，已加入白名单", label, "、".join(added))
            if not refresh.changed:
                self.state.save()
                continue
            mapping.update({"last_rate": refresh.local_rate, "source_rate": refresh.source_rate})
            if refresh.model_pricing is not None:
                mapping["model_pricing_synced"] = bool(refresh.model_pricing)
            self.state.save()
            changes = []
            if "rate_multiplier" in refresh.group_fields:
                changes.append(f"倍率 {previous_rate} → {refresh.local_rate:g}")
            if "model_pricing" in refresh.group_fields:
                changes.append("模型价格")
            if set(refresh.group_fields) - {"rate_multiplier", "model_pricing"}:
                changes.append("媒体计费")
            if refresh.account_fields:
                changes.append(f"账号成本倍率 → {refresh.source_rate:g}")
            LOG.info("%s：保留现有路由，计费已按上游更新（%s）", label, "、".join(changes))

    def _sync_account(self, selected: SelectedGroup, local_group_id: int,
                      account: dict[str, Any] | None, key: dict[str, Any]) -> tuple[int, str]:
        group_id = selected.source["id"]
        mapping = self.state.data["groups"].setdefault(str(group_id), {})
        credentials = {"base_url": self.config.upstream_base, "api_key": key["key"],
                       "model_mapping": {model: model for model in selected.models}}
        digest = hashlib.sha256(key["key"].encode()).hexdigest()
        desired = {"name": self.name(selected.source), "notes": self.marker(group_id),
                   "rate_multiplier": selected.source_rate, "concurrency": self.config.concurrency,
                   "status": "active"}
        if account is None:
            payload = {key: value for key, value in desired.items()
                       if key != "status"}
            payload.update({"platform": selected.source["platform"], "type": "apikey",
                            "credentials": credentials, "group_ids": [local_group_id],
                            "priority": self.config.priority, "upstream_billing_probe_enabled": False})
            account = self.target.request("POST", "/admin/accounts", payload)
            mapping["local_account_id"] = account["id"]
            self.state.save()
            action = "created"
        else:
            if account.get("platform") != selected.source["platform"] or account.get("type") != "apikey":
                raise SyncError(f"上游分组 {group_id}: 已有账号平台或类型发生变化")
            patch = changed_fields(account, desired)
            existing_credentials = account.get("credentials") or {}
            if (existing_credentials.get("base_url") != credentials["base_url"]
                    or existing_credentials.get("model_mapping") != credentials["model_mapping"]
                    or mapping.get("key_digest") != digest
                    or account.get("credentials_status", {}).get("has_api_key") is False):
                # Send only the fields we own; the server merges credentials and
                # does not expose secret values in read responses.
                patch["credentials"] = credentials
            if patch:
                self.target.request("PUT", f"/admin/accounts/{account['id']}", patch)
                account.update({k: v for k, v in patch.items() if k != "credentials"})
                self.concurrency_fixed += "concurrency" in patch
                self.endpoints_updated += existing_credentials.get("base_url") != credentials["base_url"]
                action = "updated"
            else:
                action = "unchanged" if local_group_id in bound_group_ids(account) else "rebound"
        ensure_account_binding(self.target, account, local_group_id, f"上游分组 {group_id}")
        if account.get("schedulable") is not True:
            self.target.request("POST", f"/admin/accounts/{account['id']}/schedulable",
                                {"schedulable": True})
            account["schedulable"] = True
            if action == "unchanged":
                action = "updated"
        mapping.update({"local_account_id": account["id"], "upstream_key_id": key["id"],
                        "key_digest": digest})
        self.state.save()
        return account["id"], action

    def load_snapshot(self, *, retry_platforms=None):
        progress("读取上游分组与专属倍率")
        groups = self.upstream.request("GET", "/groups/available")
        rates = self.upstream.request("GET", "/groups/rates")
        if not isinstance(groups, list) or (rates is not None and not isinstance(rates, dict)):
            raise SyncError("上游分组或专属倍率接口结构无效，本轮停止")
        separator = "&" if "?" in self.config.providers_path else "?"
        providers_path = self.config.providers_path + separator + "range=1h&include_media=false"
        platforms = self.config.sync_platforms if retry_platforms is None else set(retry_platforms)
        for attempt in range(len(PROVIDERS_RETRY_DELAYS) + 1):
            check_cancelled()
            progress("读取供应商大厅数据" if not attempt else
                     f"重新读取供应商大厅数据（重试 {attempt}/{len(PROVIDERS_RETRY_DELAYS)}）")
            providers = self.upstream.request("GET", providers_path, site_path=True)
            items = providers.get("items") if isinstance(providers, dict) else None
            if isinstance(items, list):
                counts = Counter(PLATFORM_LABELS.get(str(item.get("platform")), "其他")
                                 for item in items if isinstance(item, dict))
                platforms_text = "、".join(f"{name} {count}" for name, count in sorted(counts.items())) or "无渠道"
                LOG.info("供应商大厅监测渠道数量：%d（全局最少 %d；%s）", len(items),
                         self.config.providers_min_groups, platforms_text)
            else:
                LOG.info("供应商大厅响应结构无效，无法统计监测渠道数量")
            stale = isinstance(providers, dict) and providers.get("stale") is True
            if stale:
                reason = "供应商大厅快照过期"
            else:
                # Every re-read still needs a complete, current, structurally valid snapshot.
                try:
                    select_usable(groups, rates or {}, providers, self.config, self.upstream.server_time)
                except ProviderCountError as error:
                    reason = str(error)
                else:
                    pending = pending_probe_platforms(providers, self.upstream.server_time, platforms)
                    if not pending:
                        if attempt:
                            LOG.info("供应商大厅数据已恢复，重试 %d 次后继续本轮任务", attempt)
                        return groups, rates or {}, providers
                    names = "、".join(PLATFORM_LABELS.get(platform, platform) for platform in pending)
                    reason = f"供应商大厅 {names} 探测数据待刷新"
            if attempt == len(PROVIDERS_RETRY_DELAYS):
                break
            delay = PROVIDERS_RETRY_DELAYS[attempt]
            LOG.info("%s，%d 秒后自动重试（%d/%d）", reason, delay, attempt + 1, len(PROVIDERS_RETRY_DELAYS))
            progress(f"{reason}，等待 {delay} 秒后重试（{attempt + 1}/{len(PROVIDERS_RETRY_DELAYS)}）")
            sleep_interruptible(delay)
        # Exhausted probe refreshes remain excluded; stale/invalid snapshots still fail closed.
        select_usable(groups, rates or {}, providers, self.config, self.upstream.server_time)
        return groups, rates or {}, providers

    def cycle(self, *, inspect_only: bool = False, snapshot=None) -> dict[str, Any]:
        groups, rates, providers = snapshot or self.load_snapshot()
        selected, excluded = select_usable(
            groups, rates or {}, providers, self.config, self.upstream.server_time)
        report: dict[str, Any] = {
            "at": datetime.now(timezone.utc).isoformat(), "dry_run": self.config.dry_run,
            "source": self.config.upstream_base, "target": self.config.target_base,
            "source_identity": self.config.effective_upstream_identity_base,
            "target_identity": self.config.effective_target_identity_base,
            "endpoints_updated": self.endpoints_updated,
            "snapshot_generated_at": providers.get("generated_at"),
            "visible_groups": len(groups), "usable_groups": len(selected),
            "usable_models": sum(len(group.models) for group in selected),
            "excluded_reasons": dict(Counter(excluded.values())),
            "excluded": [{"upstream_id": group_id, "reason": reason}
                         for group_id, reason in sorted(excluded.items())],
            "groups": [], "actions": [], "errors": [], "pending": 0,
            "warnings": [],
            "platforms": sorted(self.config.sync_platforms), "sync_limits": dict(self.config.sync_limits),
            "provider_options": providers.get("platform_tabs", list(PLATFORMS)),
            "target_verified": False,
        }
        for group in selected:
            report["groups"].append({"upstream_id": group.source["id"],
                                     "name": self.name(group.source),
                                     "platform": group.source["platform"],
                                     "source_rate": group.source_rate, "local_rate": group.local_rate,
                                     "models": group.models,
                                     "provider_rank": group.provider_rank, "sync_order": group.sync_order,
                                     "provider_score": group.provider_score,
                                     "stats": stats_text(group.stats),
                                     "marker": self.marker(group.source["id"])})
        source_by_id = {group["id"]: group for group in groups}
        for excluded_group in report["excluded"]:
            source = source_by_id.get(excluded_group["upstream_id"], {})
            excluded_group.update({"name": source.get("name", ""),
                                   "platform": source.get("platform", "")})
        LOG.info("上游可见 %d 组；健康可用 %d 组、%d 个模型绑定；排除 %d 组",
                 len(groups), len(selected), report["usable_models"], len(excluded))
        if inspect_only:
            write_private_json(self.config.report_file, report)
            return report
        if not self.config.has_target_auth():
            raise SyncError("请先在 Web 连接配置中保存管理员访问密钥，或本地管理员邮箱和密码")
        progress("读取本地分组与账号")
        local_groups = self.target.list_all("/admin/groups")
        local_accounts = self.target.list_all("/admin/accounts") if self.config.sync_accounts else []
        managed_groups = self._discover(local_groups, "description", "local_group_id")
        managed_accounts = self._discover(local_accounts, "notes", "local_account_id")
        report["target_verified"] = True
        # Recover mappings from server-side markers after a state-file restore.
        if not self.config.dry_run:
            for group_id, local_group in managed_groups.items():
                mapping = self.state.data["groups"].setdefault(str(group_id), {})
                mapping.setdefault("local_group_id", local_group["id"])
                mapping.update({"last_status": local_group.get("status", "pending"),
                                "name": local_group.get("name"), "platform": local_group.get("platform"),
                                "last_rate": local_group.get("rate_multiplier"),
                                "models": (local_group.get("model_allowlist") or {}).get("models", [])})
                if group_id in managed_accounts:
                    mapping.setdefault("local_account_id", managed_accounts[group_id]["id"])
        self._retain_models(selected, managed_groups, report)
        selected_ids = {group.source["id"] for group in selected}
        reclaimable_platforms = self._surplus_platforms(selected, excluded, source_by_id)
        reuse_context = self.build_key_reuse_context(
            local_groups, local_accounts, selected_ids=selected_ids,
            managed_groups=managed_groups, managed_accounts=managed_accounts,
            surplus_platforms=reclaimable_platforms, excluded=excluded, report=report,
            allow_surplus_deactivation=not self.config.dry_run)
        preserved: list[int] = []  # routes kept as they are; their billing is refreshed after the updates
        # Selection limits this round's updates, never the lifetime of an existing route.
        for group_id in sorted(set(managed_groups) | set(managed_accounts)):
            if group_id in selected_ids or (self.config.group_ids and group_id not in self.config.group_ids):
                continue
            reason = excluded.get(group_id, "no_longer_accessible")
            preserved.append(group_id)
            report["actions"].append({"upstream_id": group_id, "action": "preserve", "reason": reason})
            if not self.config.dry_run:
                mapping = self.state.data["groups"].setdefault(str(group_id), {})
                mapping["last_reason"] = reason
                LOG.info("%s：本轮未选中（%s），保留现有分组与账号", group_label(group_id), reason)
        if not self.config.dry_run:
            # Discovery and exclusion only change local metadata; persist the batch once.
            self.state.save()
        sorted_groups = {}
        ready_ids: set[int] = set()
        halted = False
        for index, selected_group in enumerate(selected):
            check_cancelled()
            group_id = selected_group.source["id"]
            group = managed_groups.get(group_id)
            account = managed_accounts.get(group_id)
            priced = self.state.data["groups"].get(str(group_id), {}).get("model_pricing_synced", False)
            payload = self.group_payload(selected_group, priced)
            group_patch = changed_fields(group or {}, payload)
            # Empty and missing prices compare equal, so a new group only counts when it gets price cards.
            repriced = "model_pricing" in group_patch
            planned_action = "create" if group is None else (
                "enable" if group.get("status") != "active" else "sync")
            action = {"upstream_id": group_id, "action": planned_action,
                      "group_fields": sorted(group_patch), "model_count": len(selected_group.models)}
            report["actions"].append(action)
            if self.config.dry_run:
                ready_ids.add(group_id)
                continue
            progress(f"同步分组 {group_label(group_id, selected_group.source.get('name'))}", index + 1, len(selected))
            try:
                key = self._get_key(group_id, reuse_context=reuse_context) if self.config.sync_accounts else None
                if self.config.sync_accounts and key is None:
                    action["result"] = "pending_upstream_key"
                    report["pending"] += 1
                    mapping = self.state.data["groups"].setdefault(str(group_id), {})
                    mapping["last_reason"] = "pending_upstream_key"
                    self.state.save()
                    if group is not None:
                        preserved.append(group_id)
                    continue
                self.target.wait_pacing()
                with defer_cancellation():
                    if group is None:
                        create_payload = {key: value for key, value in payload.items() if key != "status"}
                        create_payload.update({"subscription_type": "standard", "is_exclusive": False})
                        group = self.target.request("POST", "/admin/groups", create_payload)
                        group.setdefault("status", "active")
                        local_groups.append(group)
                        managed_groups[group_id] = group
                        self.state.data["groups"].setdefault(str(group_id), {})["local_group_id"] = group["id"]
                        self.state.save()
                        action["group_result"] = "created"
                        group_patch = {}
                    else:
                        if group.get("platform") != selected_group.source["platform"]:
                            raise SyncError(f"上游分组 {group_id}: 平台发生变化，请人工确认映射")
                        # Prepare the account before publishing group changes such as new allowed models.
                        group_patch.pop("status", None)
                        action["group_result"] = ("refreshed" if stats_only(group, group_patch)
                                                  else "updated" if group_patch else "unchanged")
                    if self.config.sync_accounts:
                        account_id, account_result = self._sync_account(
                            selected_group, group["id"], account, key)
                        action.update({"account_id": account_id, "account_result": account_result})
                    if group_patch:
                        self.target.request("PUT", f"/admin/groups/{group['id']}", group_patch)
                    if repriced:
                        self.pricing_updated += 1
                        action["pricing_result"] = "updated"
                    if group.get("status") != "active":
                        self.target.request("PUT", f"/admin/groups/{group['id']}", {"status": "active"})
                        group["status"] = "active"
                        action["group_result"] = "enabled"
                    mapping = self.state.data["groups"].setdefault(str(group_id), {})
                    mapping.update({"local_group_id": group["id"], "last_status": "active",
                                    "last_reason": "healthy_models", "models": selected_group.models,
                                    "last_rate": selected_group.local_rate,
                                    "name": self.name(selected_group.source),
                                    "platform": selected_group.source["platform"],
                                    "source_rate": selected_group.source_rate,
                                    "model_pricing_synced": bool(payload.get("model_pricing"))})
                    sorted_groups[group["id"]] = group
                    ready_ids.add(group_id)
                    self.state.save()
                group_result = action["group_result"]
                account_result = action.get("account_result", "disabled")
                LOG.info("%s：分组%s，账号%s，模型 %d%s", group_label(group_id, selected_group.source.get("name")),
                         GROUP_RESULTS.get(group_result, group_result),
                         ACCOUNT_RESULTS.get(account_result, account_result), len(selected_group.models),
                         "，模型价格已更新" if repriced else "")
            except SyncError as error:
                mapping = self.state.data["groups"].setdefault(str(group_id), {})
                mapping.update({"last_status": group.get("status", "pending") if group else "pending",
                                "last_reason": "sync_update_failed"})
                self.state.save()
                if isinstance(error, APIError) and error.key_creation_limited:
                    self.key_creation_blocked = True
                    action["result"] = "pending_upstream_key"
                    mapping["last_reason"] = "pending_upstream_key"
                    self.state.save()
                    report["pending"] += 1
                    report["warnings"].append({"upstream_id": group_id, "name": selected_group.source.get("name"),
                                               "warning": str(error)})
                    LOG.warning("上游 Key 新增受限（%s），需要新 Key 的分组等待后续处理；继续更新已有分组", error.code)
                    if group is not None:
                        preserved.append(group_id)
                    continue
                report["errors"].append({"upstream_id": group_id, "name": selected_group.source.get("name"),
                                         "error": str(error)})
                LOG.error("%s：%s", group_label(group_id, selected_group.source.get("name")), error)
                if isinstance(error, APIError) and error.status in {401, 403, 429}:
                    report["pending"] += len(selected) - index
                    halted = True
                    break
        if halted:
            LOG.warning("本轮同步已中止，保留分组的计费刷新留待下一轮")
        else:
            check_cancelled()
            retiring = self._surplus_platforms(selected, excluded, source_by_id, ready_ids=ready_ids)
            self._refresh_preserved(preserved, managed_groups, managed_accounts, groups, rates, providers, report,
                                    retiring_platforms=retiring)
            check_cancelled()
            self._deactivate_surplus_groups(selected, ready_ids, excluded, source_by_id,
                                            managed_groups, managed_accounts, report, local_groups=local_groups)
        if not self.config.dry_run:
            check_cancelled()
            updates = []
            for rank, selected_group in enumerate(selected, 1):
                mapping = self.state.data["groups"].get(str(selected_group.source["id"]), {})
                local_id = mapping.get("local_group_id")
                current = sorted_groups.get(local_id)
                if current is not None and current.get("sort_order") != rank:
                    updates.append({"id": local_id, "sort_order": rank})
            if updates:
                progress(f"更新 {len(updates)} 个分组的排序")
                try:
                    self.target.request("PUT", "/admin/groups/sort-order", {"updates": updates})
                    report["sort_updated"] = len(updates)
                except SyncError as error:
                    report["errors"].append({"error": f"分组排序更新失败：{error}"})
        if not self.config.dry_run and self.config.sync_accounts:
            check_cancelled()
            progress("检查账号上游地址、并发与分组绑定")
            try:
                local_groups = self.target.list_all("/admin/groups")
                accounts = self.target.list_all("/admin/accounts")
                self._enforce_concurrency(accounts, report)
                if not halted:
                    self._enforce_upstream_base(local_groups, accounts, report)
                self._audit_bindings(local_groups, accounts, report)
            except SyncError as error:
                report["errors"].append({"error": f"同步后的账号检查失败：{error}"})
        if not self.config.dry_run and report["pending"] > 0 and self.keys is not None:
            foreign_prefixes = self._discover_foreign_key_prefixes(managed_groups)
            if foreign_prefixes:
                report["foreign_key_prefixes"] = foreign_prefixes
                top = foreign_prefixes[0]
                hint = f"（与 {top['suggested_identity_base']} 一致）" if top.get("suggested_identity_base") else ""
                LOG.warning(
                    "上游存在 %d 个其他本地身份前缀 %s%s 的历史 Key（匹配 %d 个本地分组），当前本地身份前缀为 %s；"
                    "若是同一本地 Sub2API 更换地址或重装工作台，请在工作台沿用原本地身份即可复用",
                    top["keys"], top["target_id"], hint, top["matched_groups"], self.target_id,
                )
        report["new_upstream_keys"] = self.new_keys
        report["reused_upstream_keys"] = self.reused_keys
        report["deactivated_surplus"] = self.surplus_deactivated
        report["concurrency_fixed"] = self.concurrency_fixed
        report["endpoints_updated"] = self.endpoints_updated
        report["pricing_updated"] = self.pricing_updated
        report["billing_refreshed"] = self.billing_refreshed
        report["models_added"] = self.models_added
        write_private_json(self.config.report_file, report)
        LOG.info("%s完成；错误=%d 待后续同步=%d；报告：%s",
                 "预览" if self.config.dry_run else "同步", len(report["errors"]),
                 report["pending"], self.config.report_file)
        return report


def _load_cli_config(args: argparse.Namespace) -> Config:
    from relaydesk.storage import Store

    values = Store(args.data_dir).get("config")
    if not values:
        raise SyncError("请先启动 Web 工作台并保存配置，或用 --data-dir 指定已有数据目录")
    config = Config.from_web(values, args.data_dir.resolve())
    config.dry_run = not args.apply or args.dry_run or args.inspect_upstream
    if args.group_id:
        if any(group_id <= 0 for group_id in args.group_id):
            raise SyncError("--group-id 必须为正整数")
        config.group_ids = set(args.group_id)
    if args.report:
        config.report_file = args.report.resolve()
    return config


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=Path(__file__).resolve().parent / "data" / "web")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--once", action="store_true", help="单次运行（默认）")
    mode.add_argument("--daemon", action="store_true", help="按配置的间隔持续运行")
    mode.add_argument("--inspect-upstream", action="store_true", help="只读取上游，不访问本地管理接口")
    writes = parser.add_mutually_exclusive_group()
    writes.add_argument("--apply", action="store_true", help="实际创建、更新及恢复资源，保留已有路由")
    writes.add_argument("--dry-run", action="store_true", help="只预览，禁止同步资源写入")
    parser.add_argument("--group-id", type=int, action="append", help="只处理指定上游 ID，可重复")
    parser.add_argument("--report", type=Path, help="覆盖报告文件路径")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        config = _load_cli_config(args)
        stop = threading.Event()
        def stop_handler(signum, frame):
            LOG.info("收到退出信号，本轮结束后退出")
            stop.set()
        signal.signal(signal.SIGTERM, stop_handler)
        signal.signal(signal.SIGINT, stop_handler)
        reload_config = False
        while not stop.is_set():
            started = time.monotonic()
            exit_code = 0
            try:
                if reload_config:
                    config = _load_cli_config(args)
                for _ in range(3):
                    with state_lock(config.state_file):
                        latest = _load_cli_config(args)
                        if latest.state_file != config.state_file:
                            config = latest
                            continue
                        config = latest
                        state = State(config)
                        report = Synchronizer(config, state).cycle(inspect_only=args.inspect_upstream)
                        exit_code = 1 if report["errors"] else 0
                        break
                else:
                    raise SyncError("配置连续变更，本轮退出")
            except SyncError as error:
                LOG.error("%s", error)
                exit_code = 1
            if not args.daemon:
                return exit_code
            reload_config = True
            delay = max(1, config.interval - (time.monotonic() - started))
            LOG.info("下一轮约 %.0f 秒后执行", delay)
            stop.wait(delay)
        return 0
    except SyncError as error:
        LOG.error("%s", error)
        return 1
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    import sys
    sys.modules.setdefault("sync_sub2api", sys.modules[__name__])
    raise SystemExit(main())
