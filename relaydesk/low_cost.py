"""Stable local groups (one per preferred-group rule) whose upstream channel can change
without rebinding users.

Each selector owns one local group and one forwarding account on the rule's platform,
discovered by a source marker. Subclasses only decide *which* upstream channel to route
to; creating, updating and Key reuse are shared. Existing routes are never disabled.
"""

from __future__ import annotations

import hashlib
import logging
from dataclasses import dataclass, field, replace

from provider_ranking import detector_passed, ranked_items
from sync_sub2api import (PROBE_REFRESH_REASONS, APIError, SyncError, account_is_active, changed_fields,
                          defer_cancellation, ensure_account_binding, group_label,
                          preferred_upstream_id, progress, retained_models, retention_note, route_binding_problem,
                          select_usable, with_stats)

from .rules import rule_key, rule_label
from .scoring import score_candidates

LOG = logging.getLogger("sub2api-sync")
NAME_LIMIT = 100
MISSING_MODELS = "required_models_missing"


def display_name(base, source_name):
    """`设置的名称（当前上游分组名）`, trimming the upstream part to fit the name limit."""
    source = str(source_name or "").strip()
    room = NAME_LIMIT - len(base) - 2
    if not source or room < 1:
        return base[:NAME_LIMIT]
    return f"{base}（{source[:room]}）"


@dataclass
class Context:
    now: object
    ranked: list            # provider items of the rule's platform in the hall's default order
    usable: dict            # upstream id -> SelectedGroup passing availability checks and offering every required model
    excluded: dict          # upstream id -> reason
    source_items: dict
    source_groups: dict
    missing: dict = field(default_factory=dict)   # upstream id -> required model keywords it lacks

    def name(self, group_id, item=None):
        return self.source_groups.get(group_id, {}).get("name", (item or {}).get("code", ""))

    def unavailable_reason(self, group_id):
        """Why a routed channel no longer qualifies once it has dropped out of `usable`."""
        return MISSING_MODELS if group_id in self.missing else "source_unavailable"


def missing_models(required, models):
    """Required keywords that no model name contains (case-insensitive substring match)."""
    names = [model.casefold() for model in models]
    return [keyword for keyword in required if not any(keyword.casefold() in name for name in names)]


def by_coverage(rows, protected):
    """Channels lacking the fewest of the currently routed models first; ties keep the preferred order."""
    return sorted(rows, key=lambda row: len(protected - set(row.models)))


@dataclass
class Plan:
    pool: list              # eligible channels, preferred first
    candidates: list
    current: object         # SelectedGroup for the routed channel when still eligible
    keep: bool
    switch_reason: str
    top_n: int
    extras: dict = field(default_factory=dict)
    details: dict = field(default_factory=dict)   # upstream id -> fields stored with the mapping
    notes: dict = field(default_factory=dict)     # upstream id -> extra log text


class StableGroupSelector:
    strategy = ""
    marker_tag = ""

    def __init__(self, engine, rule):
        self.engine = engine
        self.rule = rule
        self.platform = rule["platform"]
        self.label = rule_label(rule)
        self.state = engine.state
        key, data = rule_key(rule), self.state.data
        if key not in data and self.platform == "openai" and self.strategy in data:
            data[key] = data.pop(self.strategy)  # state saved when only the OpenAI groups existed
        self.mapping = data.setdefault(key, {"keys": {}})
        # The marker format predates rules; OpenAI groups keep their existing local resources.
        self.marker = f"[sub2api-{self.marker_tag}:{engine.source_id}:{self.platform}]"

    def plan(self, context, mode, current_id):
        raise NotImplementedError

    def _discover(self, rows, field_name, mapping_key):
        matches = [row for row in rows if self.marker in (row.get(field_name) or "")]
        if len(matches) > 1:
            raise SyncError(f"{self.label}分组存在重复来源标记，请处理后重试")
        mapped = next((row for row in rows if row["id"] == self.mapping.get(mapping_key)), None)
        if mapped is not None and self.marker not in (mapped.get(field_name) or ""):
            raise SyncError(f"{self.label}分组的来源标记被修改，已停止更新")
        row = matches[0] if matches else None
        if row is not None:
            if row.get("platform") != self.platform or (field_name == "notes" and row.get("type") != "apikey"):
                raise SyncError(f"{self.label}分组的平台或转发类型发生变化")
            self.mapping.setdefault(mapping_key, row["id"])
        return row

    def _preserve(self, group, result, reason, decision):
        """Record a deferred check without changing the group's route or account."""
        self.mapping["status"] = group.get("status", "pending") if group else "pending"
        self.mapping["reason"] = reason
        self.state.save()
        return self._result(result, decision)

    def _refresh_billing(self, context, rates, group, account, result):
        """A kept route gains models its channel newly declares and bills at the channel's upstream rate and prices."""
        current_id = self.mapping.get("upstream_id")
        if type(current_id) is not int:
            current_id = preferred_upstream_id(group)
        source = context.source_groups.get(current_id)
        if (self.engine.config.sync_accounts and account_is_active(account)
                and (account.get("credentials") or {}).get("base_url") != self.engine.config.upstream_base):
            key_id = (self.mapping.get("keys") or {}).get(str(current_id))
            digest = self.mapping.get("key_digest")
            name = (source or {}).get("name")
            route_label = f"{self.label}：保留路由 {group_label(current_id, name)}" if type(current_id) is int else self.label
            if self.mapping.get("key_uncertain"):
                LOG.warning("%s：账号上次凭据更新结果未确认，暂未更新转发账号上游地址", route_label)
                return
            if problem := route_binding_problem(account, group, self.mapping):
                LOG.warning("%s：%s，暂未更新转发账号上游地址", route_label, problem)
                return
            try:
                key = self.engine.refresh_account_base_url(
                    account, current_id, key_id, digest, route_label, allow_key_name_fallback=not digest)
            except SyncError as error:
                result["errors"].append({"upstream_id": current_id, "name": name, "error": f"上游地址更新失败：{error}"})
                LOG.error("%s：上游地址更新失败：%s", route_label, error)
            else:
                if key is not None and not digest:
                    self.mapping["key_digest"] = hashlib.sha256(key["key"].encode()).hexdigest()
                    self.mapping.setdefault("keys", {})[str(current_id)] = key["id"]
                    self.mapping["upstream_id"] = current_id
        if group is None or source is None:
            return  # nothing routed yet, or the upstream no longer lists the channel
        label = group_label(current_id, source.get("name"))
        try:
            if source.get("platform") != self.platform:
                raise SyncError(f"上游分组 {current_id}: 平台发生变化，请人工确认")
            item = context.source_items.get(current_id)
            added = [] if self.mapping.get("key_uncertain") else self.engine.add_declared_models(
                current_id, item if (item or {}).get("platform") == self.platform else None, group, account,
                (self.mapping.get("keys") or {}).get(str(current_id)), self.mapping.get("key_digest"),
                f"{self.label}：保留路由 {label}")
            # Prices follow the allowlist, so they are worked out after any added models.
            refresh = self.engine.billing_refresh(source, rates, item, group, account,
                                                  self.mapping.get("model_pricing_synced", False))
            if refresh.changed:
                self.engine.apply_billing(group, account, refresh)
        except SyncError as error:
            result["errors"].append({"upstream_id": current_id, "name": source.get("name"),
                                     "error": f"保留路由的模型或计费刷新失败：{error}"})
            LOG.error("%s：保留路由 %s 的模型或计费刷新失败：%s", self.label, label, error)
            return
        if added:
            self.mapping["models"] = group["model_allowlist"]["models"]
            LOG.info("%s：保留路由 %s，上游新增模型 %s，已加入白名单", self.label, label, "、".join(added))
        if not refresh.changed:
            return
        self.mapping.update(source_rate=refresh.source_rate, local_rate=refresh.local_rate)
        if refresh.model_pricing is not None:
            self.mapping["model_pricing_synced"] = bool(refresh.model_pricing)
        LOG.info("%s：保留路由 %s，计费已按上游更新（倍率 %g）", self.label, label, refresh.local_rate)

    def reconcile(self, snapshot, *, mode="ranking", upstream_id=None):
        engine, config = self.engine, self.engine.config
        manual = upstream_id is not None
        if manual and (type(upstream_id) is not int or upstream_id < 1):
            raise SyncError("请选择有效的上游渠道 ID")
        if manual and (not self.rule["enabled"] or not config.sync_accounts):
            raise SyncError("请先启用此优选分组并开启同步转发账号，再手动切换")
        groups, rates, providers = snapshot
        now = engine.upstream.server_time
        progress(f"{self.label}：评估候选渠道")
        # Validate freshness/completeness before considering any route updates.
        candidate_config = replace(config, sync_limits={self.platform: 0})
        usable, excluded = select_usable(groups, rates, providers, candidate_config, now)
        # A channel lacking a required model never qualifies; the next one in order takes its place.
        missing = {row.source["id"]: lacking for row in usable
                   if (lacking := missing_models(self.rule["require_models"], row.models))}
        excluded.update(dict.fromkeys(missing, MISSING_MODELS))
        context = Context(now, ranked_items(providers, now, {self.platform}),
                          {row.source["id"]: row for row in usable if row.source["id"] not in missing}, excluded,
                          {item["group_id"]: item for item in providers["items"]}, {group["id"]: group for group in groups},
                          missing)
        current_id = self.mapping.get("upstream_id")
        # What users can call through this group now; a switch keeps as much of it as the candidates allow.
        protected = ({model for model in self.mapping.get("models") or [] if isinstance(model, str)}
                     if current_id is not None else set())
        active = self.rule["enabled"] and config.sync_accounts
        current_row = context.usable.get(current_id)
        if current_row is not None and active:
            # Required models above follow the hall's declaration as it is; only the routed models are retained.
            previous = self.mapping.get("model_missing_since")
            current_row.models, kept = retained_models(current_row.models, protected, previous, now)
            if kept:
                self.mapping["model_missing_since"] = kept
            else:
                self.mapping.pop("model_missing_since", None)
            if note := retention_note(protected, current_row.models, kept, previous):
                LOG.info("%s：当前渠道 %s %s", self.label, group_label(current_id, context.name(current_id)), note)
        plan = self.plan(context, mode, current_id)
        for candidate in plan.candidates:
            if candidate["reason"] == MISSING_MODELS:
                candidate["missing_models"] = missing[candidate["upstream_id"]]
            row = context.usable.get(candidate["upstream_id"])
            if (candidate["eligible"] and row is not None and candidate["upstream_id"] != current_id
                    and (lacking := sorted(protected - set(row.models)))):
                candidate["lacks_current"] = lacking
        if plan.switch_reason == MISSING_MODELS:
            LOG.info("%s：当前渠道 %s 缺少必需模型（%s），重新选择", self.label,
                     group_label(current_id, context.name(current_id)), "、".join(missing[current_id]))
        result = {"checked_at": now.isoformat(), "mode": mode, "candidates": plan.candidates, "errors": [], "pending": 0,
                  "top_n": plan.top_n, **plan.extras}
        if manual:
            result["requested_upstream_id"] = upstream_id
            if not any(row.source["id"] == upstream_id for row in plan.pool):
                raise SyncError(f"{self.label}：所选渠道已不符合候选条件，请刷新检测结果后重试")
        progress(f"{self.label}：读取本地分组与账号")
        local_groups = engine.target.list_all("/admin/groups")
        accounts = engine.target.list_all("/admin/accounts")
        group = self._discover(local_groups, "description", "local_group_id")
        account = self._discover(accounts, "notes", "local_account_id")
        if not active:
            return self._preserve(group, result, "selector_disabled", "paused")
        keep, switch_reason, pool = plan.keep, plan.switch_reason, plan.pool
        options = by_coverage(pool, protected)  # failover order when the chosen channel has no Key
        if manual:
            selected = next(row for row in pool if row.source["id"] == upstream_id)
            keep, decision, switch_reason = False, "manual", "manual_switch"
        elif keep:
            selected, decision = plan.current, "retained"
        else:
            # A usable current channel is only left for better-ranked ones.
            position = next((index for index, row in enumerate(pool) if row.source["id"] == current_id), None)
            preferred = pool[:position] if position else pool
            options = by_coverage(preferred, protected)
            selected = options[0] if options else None
            decision = "selected" if current_id is None else "replaced"
            if selected is not None and selected is not preferred[0]:
                result["coverage_preferred"] = True
                LOG.info("%s：%s 缺少当前模型 %s，改选能保留更多当前模型的 %s", self.label,
                         group_label(preferred[0].source["id"], preferred[0].source.get("name")),
                         "、".join(sorted(protected - set(preferred[0].models))),
                         group_label(selected.source["id"], selected.source.get("name")))
        if selected is None:
            result["pending"] = 1
            reasons = {candidate["reason"] for candidate in plan.candidates}
            waiting = bool(reasons & PROBE_REFRESH_REASONS) and reasons <= (
                PROBE_REFRESH_REASONS | {"monitoring_disabled_or_unknown"})
            if waiting:
                LOG.info("%s：上游探测数据待刷新，保留现有路由，%d 分钟后自动重试", self.label, self.rule["retry_minutes"])
            else:
                LOG.warning("%s：前 %d 名暂无符合检测条件的可用渠道，保留现有路由，后续自动重试", self.label, plan.top_n)
            self._refresh_billing(context, rates, group, account, result)
            return self._preserve(group, result, "probe_refresh_pending" if waiting else "no_healthy_candidates", "no_candidates")
        result["switch_reason"] = switch_reason or None
        # Prepare a usable Key before changing the existing route.
        group_id = selected.source["id"]
        progress(f"{self.label}：{'手动切换到' if manual else '保持' if keep else '选用' if current_id is None else '切换到'} "
                 f"{group_label(group_id, selected.source.get('name'))}")
        try:
            key = engine._get_key(group_id)
        except APIError as error:
            if error.status != 429 and not error.key_creation_limited:
                raise
            engine.key_creation_blocked = True
            key = None
        if key is None:
            pool_ids = {row.source["id"] for row in pool}
            extra_groups = pool_ids | set(engine.reserved_sync_groups)
            if type(current_id) is int:
                extra_groups.add(current_id)
            extra_keys = {key_id for source, key_id in (self.mapping.get("keys") or {}).items()
                          if type(key_id) is int and source.isdigit() and int(source) in extra_groups}
            reuse_context = engine.build_key_reuse_context(
                local_groups, accounts, selected_ids=set(engine.reserved_sync_groups),
                extra_reserved_group_ids=extra_groups, extra_reserved_key_ids=extra_keys,
                allow_surplus_deactivation=False)
            previous_blocked = engine.key_creation_blocked
            engine.key_creation_blocked = True
            try:
                key = engine._get_key(group_id, reuse_context=reuse_context)
            finally:
                engine.key_creation_blocked = previous_blocked
        if key is None and not manual:
            # Creation limits must not prevent failover to a candidate with a retained Key.
            for alternative in (row for row in options if row.source["id"] != group_id):  # preferred first
                # Do not create another Key as a side effect of a per-cycle cap.
                previous_blocked = engine.key_creation_blocked
                engine.key_creation_blocked = True
                try:
                    key = engine._get_key(alternative.source["id"])
                finally:
                    engine.key_creation_blocked = previous_blocked
                if key is not None:
                    selected, group_id, keep, decision = alternative, alternative.source["id"], False, "fallback_existing_key"
                    result.pop("coverage_preferred", None)  # described the first choice, not this fallback
                    LOG.warning("%s：Key 创建受限，改用已保留 Key 的可用候选 %s", self.label,
                                group_label(group_id, alternative.source.get("name")))
                    break
        if key is None:
            result["pending"] = 1
            LOG.warning("%s：候选 %s 等待上游 Key，保留现有路由和已有 Key，后续自动重试", self.label,
                        group_label(group_id, selected.source.get("name")))
            self._refresh_billing(context, rates, group, account, result)
            return self._preserve(group, result, "pending_upstream_key", "pending")
        dropped = sorted(protected - set(selected.models)) if group_id != current_id else []
        if dropped:
            result["dropped_models"] = dropped
            LOG.warning("%s：%s 不提供当前分组的模型 %s，切换后这些模型将不可用", self.label,
                        group_label(group_id, selected.source.get("name")), "、".join(dropped))
        self.mapping.setdefault("keys", {})[str(group_id)] = key["id"]
        self.state.save()
        name = display_name(self.rule["name"], selected.source.get("name"))
        desired = engine.group_payload(selected, self.mapping.get("model_pricing_synced", False))
        desired.update(name=name, description=with_stats(self.marker + f"\n上游分组 #{group_id} · {selected.source['name']}",
                                                         selected.stats))
        desired.pop("status")
        credentials = {"base_url": config.upstream_base, "api_key": key["key"],
                       "model_mapping": {model: model for model in selected.models}}
        digest = hashlib.sha256(key["key"].encode()).hexdigest()
        account_desired = {"name": name, "notes": self.marker, "rate_multiplier": selected.source_rate,
                           "concurrency": config.concurrency, "status": "active"}
        group_patch = changed_fields(group or {}, desired)
        pricing_changed = "model_pricing" in group_patch
        account_patch = changed_fields(account or {}, account_desired)
        old_credentials = (account or {}).get("credentials") or {}
        if (self.mapping.get("key_digest") != digest or self.mapping.get("upstream_id") != group_id
                or old_credentials.get("base_url") != config.upstream_base
                or old_credentials.get("model_mapping") != credentials["model_mapping"]
                or (account or {}).get("credentials_status", {}).get("has_api_key") is False):
            account_patch["credentials"] = credentials
        # Update in place as one cancellation unit so account, group, and state stay consistent.
        engine.target.wait_pacing()
        with defer_cancellation():
            if group is None:
                group = engine.target.request("POST", "/admin/groups", {
                    **desired, "status": "active", "subscription_type": "standard", "is_exclusive": False})
                self.mapping["local_group_id"] = group["id"]
                self.state.save()
                group_patch = {}
            if account is None:
                account = engine.target.request("POST", "/admin/accounts", {
                    **account_desired,
                    "platform": self.platform, "type": "apikey", "credentials": credentials,
                    "group_ids": [group["id"]], "priority": config.priority, "upstream_billing_probe_enabled": False})
                self.mapping.pop("key_uncertain", None)
                self.mapping.update(local_account_id=account["id"], upstream_id=group_id, key_digest=digest)
                self.state.save()
            elif account_patch:
                key_changing = "credentials" in account_patch and self.mapping.get("key_digest") != digest
                if key_changing:
                    self.mapping["key_uncertain"] = True
                    self.state.save()
                engine.target.request("PUT", f"/admin/accounts/{account['id']}", account_patch)
                if "credentials" in account_patch:
                    self.mapping.pop("key_uncertain", None)
                    self.mapping.update(local_account_id=account["id"], upstream_id=group_id, key_digest=digest)
                    self.state.save()
                    if old_credentials.get("base_url") != config.upstream_base:
                        engine.endpoints_updated += 1
                engine.concurrency_fixed += "concurrency" in account_patch
            ensure_account_binding(engine.target, account, group["id"], self.label)
            if account.get("schedulable") is not True:
                engine.target.request("POST", f"/admin/accounts/{account['id']}/schedulable", {"schedulable": True})
            if group_patch:
                engine.target.request("PUT", f"/admin/groups/{group['id']}", group_patch)
            engine.pricing_updated += pricing_changed
            if group.get("status") != "active":
                engine.target.request("PUT", f"/admin/groups/{group['id']}", {"status": "active"})
            self.mapping.pop("baseline_rate", None)
            if group_id != current_id:
                self.mapping.pop("model_missing_since", None)  # retention belongs to the channel it was observed on
            self.mapping.update(local_group_id=group["id"], local_account_id=account["id"],
                                upstream_id=group_id, name=name, source_name=selected.source["name"],
                                source_rate=selected.source_rate, local_rate=selected.local_rate, models=selected.models,
                                key_digest=digest, status="active", reason="healthy_models", provider_rank=selected.provider_rank,
                                model_pricing_synced=bool(desired.get("model_pricing")), **plan.details.get(group_id, {}))
            self.state.save()
        LOG.info("%s：%s %s，大厅排名 %d%s，适用倍率 %g，模型 %d", self.label, "手动选用" if manual else "保持" if keep else "选用",
                 group_label(group_id, selected.source.get("name")), selected.provider_rank,
                 plan.notes.get(group_id, ""), selected.source_rate, len(selected.models))
        return self._result(result, decision)

    def _result(self, result, decision):
        public = {key: value for key, value in self.mapping.items() if key not in {"key_digest", "keys", "key_uncertain"}}
        key_ids = sorted(set(self.mapping.get("keys", {}).values()))
        return {**result, **public, "decision": decision, "retained_keys": len(key_ids), "retained_key_ids": key_ids,
                "strategy": self.strategy, "platform": self.platform, "label": self.label}


class LowCostSelector(StableGroupSelector):
    """Price-led composite score over the hall's top N, with rank-drop hysteresis."""

    strategy = "low_cost"
    marker_tag = "lowcost"

    def plan(self, context, mode, current_id):
        top_n = self.rule["top_n"]
        top = context.ranked[:top_n]
        top_ids = {item["group_id"] for item in top}
        # Case-insensitive substring match on the upstream group name; excluded channels never backfill the top N.
        keywords = [keyword.casefold() for keyword in self.rule["exclude_keywords"]]
        blocked = {group_id for group_id, group in context.source_groups.items()
                   if keywords and any(keyword in (group.get("name") or "").casefold() for keyword in keywords)}
        eligible = {group_id: row for group_id, row in context.usable.items() if group_id not in blocked
                    and (not self.rule["require_detection"] or detector_passed(context.source_items[group_id]))}
        # Score only channels inside the hall's top N that pass every availability gate.
        pool = [eligible[item["group_id"]] for item in top if item["group_id"] in eligible]
        weights = self.rule["weights"]
        scores = score_candidates(((row.source["id"], row.source_rate, context.source_items[row.source["id"]]) for row in pool),
                                  weights, context.now)
        pool.sort(key=lambda row: (-scores[row.source["id"]]["score"], row.provider_rank, row.source["id"]))
        score_rank = {row.source["id"]: index for index, row in enumerate(pool, 1)}
        candidates = []
        for rank, item in enumerate(top, 1):
            group_id = item["group_id"]
            selected = eligible.get(group_id)
            reason = "" if selected else "keyword_excluded" if group_id in blocked else context.excluded.get(group_id, "model_detection_not_passed")
            detail = scores.get(group_id, {})
            candidates.append({"upstream_id": group_id, "name": context.name(group_id, item),
                               "provider_rank": rank, "eligible": selected is not None,
                               "source_rate": selected.source_rate if selected else None, "reason": reason,
                               "score": detail.get("score"), "score_rank": score_rank.get(group_id),
                               "parts": detail.get("parts"), "metrics": detail.get("metrics")})
        candidates.sort(key=lambda row: (row["score_rank"] is None, row["score_rank"] or 0, row["provider_rank"]))
        tolerance = self.rule["rank_tolerance"]
        current = eligible.get(current_id)
        current_rank = score_rank.get(current_id)
        if current_id is None:
            keep, switch_reason = False, ""
        elif current is None:
            # Availability checks switch immediately: closed, unreachable, unhealthy, newly excluded or missing a model.
            keep, switch_reason = False, "keyword_excluded" if current_id in blocked else context.unavailable_reason(current_id)
        elif mode == "health":
            keep, switch_reason = True, ""
        elif current_id not in top_ids:
            keep, switch_reason = False, "outside_top_ten"
        elif current_rank > 1 + tolerance:
            keep, switch_reason = False, "rank_dropped"
            LOG.info("%s：当前渠道 %s 综合评分降至第 %d 名，超过允许下降的 %d 名，重新选择",
                     self.label, group_label(current_id, context.name(current_id)), current_rank, tolerance)
        else:
            keep, switch_reason = True, ""
        details = {group_id: {"score": detail["score"], "score_rank": score_rank[group_id]} for group_id, detail in scores.items()}
        notes = {group_id: f"，综合评分 {detail['score']}（第 {score_rank[group_id]} 名）" for group_id, detail in scores.items()}
        return Plan(pool, candidates, current, keep, switch_reason, top_n,
                    extras={"rank_tolerance": tolerance, "weights": weights, "current_score_rank": current_rank},
                    details=details, notes=notes)


class BestSourceSelector(StableGroupSelector):
    """The hall's default #1 available channel, kept until it leaves the top K."""

    strategy = "best_source"
    marker_tag = "bestsource"

    def plan(self, context, mode, current_id):
        keep_top = self.rule["keep_top"]
        top = context.ranked[:keep_top]
        pool = [context.usable[item["group_id"]] for item in top if item["group_id"] in context.usable]
        candidates = [{"upstream_id": item["group_id"], "name": context.name(item["group_id"], item), "provider_rank": rank,
                       "eligible": item["group_id"] in context.usable,
                       "source_rate": context.usable[item["group_id"]].source_rate if item["group_id"] in context.usable else None,
                       "reason": "" if item["group_id"] in context.usable else context.excluded.get(item["group_id"], "availability_unknown")}
                      for rank, item in enumerate(top, 1)]
        current = context.usable.get(current_id)
        rank_of = {item["group_id"]: rank for rank, item in enumerate(context.ranked, 1)}
        if current_id is None:
            keep, switch_reason = False, ""
        elif current is None:
            keep, switch_reason = False, context.unavailable_reason(current_id)
        elif rank_of.get(current_id, keep_top + 1) > keep_top:
            keep, switch_reason = False, "outside_top_ten"
            LOG.info("%s：当前渠道 %s 跌出默认排序前 %d 名，重新选择", self.label,
                     group_label(current_id, context.name(current_id)), keep_top)
        else:
            keep, switch_reason = True, ""
        return Plan(pool, candidates, current, keep, switch_reason, keep_top,
                    extras={"keep_top": keep_top, "current_provider_rank": rank_of.get(current_id)})
