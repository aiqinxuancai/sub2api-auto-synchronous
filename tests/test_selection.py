"""Ranking, top-N policy and the stable lowest-price group's lifecycle."""

import copy
import hashlib
import logging
import unittest
from dataclasses import replace
from datetime import datetime, timezone
from decimal import Decimal
from unittest.mock import call, patch

from provider_ranking import default_score, detector_passed, ranked_items
from relaydesk.low_cost import BestSourceSelector, LowCostSelector
from relaydesk.scoring import DEFAULT_WEIGHTS, score_candidates
from relaydesk.rules import legacy_rule, new_rule
from sync_sub2api import State, SyncError, Synchronizer, select_usable
import test_sync
from test_sync import iso_after


def assert_no_route_disables(test, requests):
    forbidden = [(method, path, body) for method, path, body in requests
                 if method == "DELETE" or (isinstance(body, dict)
                 and (body.get("status") == "inactive" or body.get("schedulable") is False))]
    test.assertEqual(forbidden, [], "Preferred-group checks must never disable routes")


class RankingTests(unittest.TestCase):
    def test_default_score_normalizes_missing_measurements_and_image_tps(self):
        now = datetime.now(timezone.utc)
        item = {"rate_multiplier": .05, "success_rates": {"1h": 1}, "summary_tps": 40,
                "runtime_trimmed_avg_ttft_ms": 2000, "runtime_trimmed_avg_has_data": True,
                "runtime_trimmed_avg_sample_count": 1, "runtime_cache_1h": {"ready": True, "cache_hit_rate": .92},
                "effective_input_price_per_million_1h": .05}
        self.assertAlmostEqual(default_score(item, {}, now), 100)
        self.assertAlmostEqual(default_score({"success_rates": {"1h": 1}}, {}, now), 4000 / 140)
        item["hall_metrics"] = {"chart": {"image": True}}
        self.assertAlmostEqual(default_score(item, {}, now), 10000 / 120)

    def test_failover_then_health_then_score_then_id(self):
        def item(group_id, health, success, failover=True):
            return {"group_id": group_id, "platform": "openai", "visible_in_hall": True,
                    "detections_enabled": True, "model_cards": [{"health": health, "probe_state": "enabled"}],
                    "success_rates": {"1h": success}, "hall_metrics": {"automatic_failover_enabled": failover}}
        items = [item(1, "healthy", 1, False), item(6, "healthy", .75), item(3, "failed", 1),
                 item(5, "healthy", 1), item(4, "healthy", 1), item(2, "insufficient", 1)]
        self.assertEqual([i["group_id"] for i in ranked_items({"items": items}, datetime.now(timezone.utc))],
                         [4, 5, 6, 2, 3, 1])

    def test_reputation_expiry_and_detector_bonus(self):
        now = datetime.now(timezone.utc)
        item = {"success_rates": {"1h": 1}, "reputation": {
            "popularity_range": "1h", "popularity_share": 1, "stars": 5,
            "popularity_expires_at": iso_after(), "review_expires_at": iso_after()},
            "model_detection": {"applicable": True, "status": "passed",
                "stage_enabled": {"detection": True, "text": False},
                "stages": {"detection": {"state": "completed"}}}}
        base = 4000 / 140
        self.assertAlmostEqual(default_score(item, {}, now), base * 1.6)
        item["reputation"]["review_expires_at"] = iso_after(-30)
        self.assertAlmostEqual(default_score(item, {}, now), base * 1.4)
        item["model_detection"]["stage_enabled"]["text"] = True
        self.assertFalse(detector_passed(item))


class SelectionIntegrationTests(unittest.TestCase):
    setUp = test_sync.SyncIntegrationTests.setUp
    tearDown = test_sync.SyncIntegrationTests.tearDown
    cycle = test_sync.SyncIntegrationTests.cycle

    def all_healthy(self):
        self.fake.healthy_group_ids = {group["id"] for group in self.fake.groups}
        self.fake.provider_overrides = {7: {"success_rates": {"1h": .7}},
                                        8: {"success_rates": {"1h": 1}},
                                        9: {"success_rates": {"1h": .8}}}

    def test_ranked_key_creation_and_owned_local_sort_order(self):
        self.all_healthy()
        self.config.max_new_keys = 1
        report = self.cycle()
        self.assertEqual([row["upstream_id"] for row in report["groups"]], [8, 9, 7])
        self.assertEqual(self.fake.keys[0]["group_id"], 8)
        self.assertEqual(report["pending"], 2)
        self.config.max_new_keys = 10
        self.cycle()
        self.assertEqual([row["group_id"] for row in self.fake.keys], [8, 9, 7])
        state = State(self.config).data["groups"]
        for rank, source_id in enumerate((8, 9, 7), 1):
            row = next(row for row in self.fake.local_groups if row["id"] == state[str(source_id)]["local_group_id"])
            self.assertEqual(row["sort_order"], rank)
        self.assertNotIn("sort_order", self.fake.local_groups[0])

    def test_top_n_shrink_expand_reuses_resources_and_keys(self):
        self.all_healthy()
        self.cycle()
        previous = copy.deepcopy(State(self.config).data["groups"])
        routes = copy.deepcopy((self.fake.local_groups, self.fake.accounts, self.fake.keys))
        self.fake.requests.clear()
        self.config.sync_limits = {"openai": 1}
        self.config.disable_unavailable = True  # Legacy settings cannot re-enable cleanup.
        report = self.cycle()
        self.assertEqual([row["upstream_id"] for row in report["groups"]], [8])
        self.assertEqual(len(self.fake.keys), 3)
        self.assertEqual(len(self.fake.local_groups), len(routes[0]))
        self.assertEqual(len(self.fake.accounts), len(routes[1]))
        self.assertEqual(len(self.fake.keys), len(routes[2]))
        selected = next(row for row in self.fake.local_groups if ":8]" in row.get("description", ""))
        self.assertEqual(selected["status"], "active")
        for source_id in (7, 9):
            group = next(row for row in self.fake.local_groups
                         if f":{source_id}]" in row.get("description", ""))
            self.assertEqual(group["status"], "inactive")
        self.assertTrue(any(body.get("status") == "inactive" for _, _, body in self.fake.mutations()
                            if isinstance(body, dict)))
        for source_id in (7, 9):
            self.assertEqual(State(self.config).data["groups"][str(source_id)]["last_status"], "inactive")
        self.config.sync_limits = {"openai": 0}
        self.cycle()
        for source_id in (7, 8, 9):
            mapping = State(self.config).data["groups"][str(source_id)]
            self.assertEqual(mapping["last_status"], "active")
            self.assertEqual(mapping["local_group_id"], previous[str(source_id)]["local_group_id"])
        self.assertEqual(len(self.fake.keys), 3)

    def test_default_openai_and_other_platform_policy(self):
        self.all_healthy()
        self.fake.groups[1]["platform"] = "gemini"
        report = self.cycle()
        self.assertEqual({row["platform"] for row in report["groups"]}, {"openai"})
        self.config.sync_limits = {"gemini": 0}
        self.config.disable_unavailable = False
        self.cycle()
        self.assertEqual(State(self.config).data["groups"]["7"]["last_status"], "active")
        self.assertEqual(State(self.config).data["groups"]["8"]["last_status"], "active")
        self.config.sync_limits = {}
        self.cycle()
        self.assertTrue(all(row.get("last_status") == "active" for row in State(self.config).data["groups"].values()))
        self.assertEqual(len(self.fake.keys), 3)

    def test_each_platform_has_its_own_top_n(self):
        self.all_healthy()
        self.fake.groups[0]["platform"] = "gemini"
        self.config.sync_limits = {"openai": 1, "gemini": 1}
        report = self.cycle()
        self.assertEqual({row["upstream_id"] for row in report["groups"]}, {7, 8})
        self.config.sync_limits = {"openai": 0, "gemini": 1}
        report = self.cycle()
        self.assertEqual({row["upstream_id"] for row in report["groups"]}, {7, 8, 9})
        self.assertEqual(report["sync_limits"], {"openai": 0, "gemini": 1})

    def test_unhealthy_top_rank_does_not_consume_slot_and_next_healthy_backfills(self):
        self.all_healthy()
        self.config.sync_limits = {"openai": 1}
        self.fake.provider_overrides[8]["probe_expires_at"] = iso_after(-30)
        report = self.cycle()
        self.assertEqual(report["usable_groups"], 1)
        selected_ids = [row["upstream_id"] for row in report["groups"]]
        self.assertEqual(len(selected_ids), 1)
        self.assertNotIn(8, selected_ids)
        self.assertEqual(report["excluded_reasons"], {"outside_sync_top_n": 1, "probe_expired": 1})

    def test_hidden_groups_are_excluded_even_with_healthy_models(self):
        self.fake.provider_overrides[7] = {"visible_in_hall": False}
        report = self.cycle()
        self.assertEqual(report["usable_groups"], 0)
        self.assertEqual(report["excluded"][0]["reason"], "not_visible_in_hall")

    def test_routes_retired_as_surplus_are_not_given_new_models_first(self):
        self.all_healthy()
        self.cycle()
        self.fake.model_health["model-d"] = "failed"  # newly declared by every upstream group
        self.config.sync_limits = {"openai": 1}
        report = self.cycle()
        self.assertEqual(report["models_added"], 0)
        retired = [row for row in self.fake.local_groups if row.get("status") == "inactive"]
        self.assertEqual(len(retired), 2)
        self.assertTrue(all(row["model_allowlist"]["models"] == test_sync.DECLARED for row in retired))
        kept = next(row for row in self.fake.local_groups if ":8]" in row.get("description", ""))
        self.assertEqual(kept["model_allowlist"]["models"], test_sync.DECLARED + ["model-d"])

    def test_domain_switch_migrates_preserved_routes_and_leaves_retired_accounts_untouched(self):
        original = self.config.upstream_base
        self.fake.groups.extend([
            {"id": 10, "name": "Gemini", "platform": "gemini", "status": "active", "rate_multiplier": 1},
            {"id": 11, "name": "Surplus", "platform": "openai", "status": "active", "rate_multiplier": 1},
        ])
        self.all_healthy()
        self.config.sync_limits = {"openai": 0, "gemini": 0}
        self.assertEqual(self.cycle()["errors"], [])
        self.config.sync_limits["openai"] = 1
        self.assertEqual(self.cycle()["deactivated_surplus"], 3)
        self.config.sync_limits["openai"] = 0
        self.config.group_ids = {7, 8, 9, 10}
        self.assertEqual(self.cycle()["errors"], [])

        mapping = State(self.config).data["groups"]
        by_source = {source: next(account for account in self.fake.accounts
                                  if account["id"] == mapping[str(source)]["local_account_id"])
                     for source in (7, 8, 9, 10, 11)}
        self.assertEqual((by_source[11]["status"], by_source[11]["schedulable"]), ("inactive", False))
        self.assertTrue(all(by_source[source]["status"] == "active" for source in (7, 8, 9, 10)))
        previous = copy.deepcopy(by_source)
        old_keys = copy.deepcopy(self.fake.keys)
        self.fake.healthy_group_ids.remove(7)
        self.config = replace(self.config, upstream_base=original + "-v2", upstream_identity_base=original,
                              sync_limits={"openai": 1}, dry_run=True)
        self.fake.requests.clear()
        preview = self.cycle()
        exclusions = {row["upstream_id"]: row["reason"] for row in preview["excluded"]}
        self.assertEqual((exclusions[7], exclusions[9], exclusions[10]),
                         ("no_healthy_models", "outside_sync_top_n", "platform_not_selected"))
        self.assertEqual(preview["endpoints_updated"], 0)
        self.assertEqual(self.fake.mutations(), [])

        self.config.dry_run = False
        report = self.cycle()

        self.assertEqual((report["errors"], report["warnings"], report["endpoints_updated"]), ([], [], 4))
        self.assertEqual({row["account_id"] for row in report["actions"] if row["action"] == "update_upstream_base"},
                         {by_source[source]["id"] for source in (7, 9, 10)})
        for source in (7, 8, 9, 10):
            with self.subTest(source=source):
                before, after = previous[source], by_source[source]
                self.assertEqual(after["credentials"], {**before["credentials"], "base_url": self.config.upstream_base})
                self.assertEqual(after["group_ids"], before["group_ids"])
        self.assertEqual(by_source[11], previous[11])
        self.assertEqual(self.fake.keys, old_keys)
        self.assertFalse(any(path.startswith("/up-v2/") for _, path, _ in self.fake.mutations()))

    def test_key_reuse_reserves_all_active_duplicate_preferred_routes_and_state_references(self):
        engine = Synchronizer(self.config, State(self.config))
        low = f"[sub2api-lowcost:{engine.source_id}:openai]"
        best = f"[sub2api-bestsource:{engine.source_id}:openai]"
        gemini = f"[sub2api-bestsource:{engine.source_id}:gemini]"
        groups = [{"id": local_id, "description": f"{marker}\n上游分组 #{group_id}", "status": status}
                  for local_id, marker, group_id, status in (
                      (11, low, 7, "active"), (12, low, 8, "inactive"), (13, low, 9, "inactive"),
                      (14, best, 10, "active"), (15, best, 11, "inactive"), (16, gemini, 12, "inactive"))]
        accounts = [
            {"id": 21, "notes": low, "status": "inactive", "schedulable": True},
            {"id": 22, "notes": low, "status": "inactive", "schedulable": False},
            {"id": 23, "notes": gemini, "status": "inactive", "schedulable": False},
            {"id": 24, "notes": "原绑定账号", "status": "active"},
        ]
        engine.state.data.update({
            "low_cost:openai": {"upstream_id": 20, "keys": {"20": 30}},
            "best_source:gemini": {"upstream_id": 21, "keys": {"21": 31}, "local_account_id": 24},
        })

        reuse = engine.build_key_reuse_context(groups, accounts)

        self.assertEqual(reuse.reserved_group_ids, {7, 8, 9, 10, 20, 21})
        self.assertEqual(reuse.reserved_key_ids, {30, 31})

    def test_fatal_error_pending_count_uses_rank_order(self):
        self.all_healthy()
        self.fake.deny_groups = True
        report = self.cycle()
        self.assertEqual(report["actions"][0]["upstream_id"], 8)
        self.assertEqual(report["pending"], 3)


class LowCostTests(unittest.TestCase):
    setUp = test_sync.SyncIntegrationTests.setUp
    tearDown = test_sync.SyncIntegrationTests.tearDown

    def check(self, mode="ranking", require_models=(), **settings):
        engine = Synchronizer(self.config, State(self.config))
        self.fake.healthy_group_ids = getattr(self, "healthy", {7, 8, 9})
        rule = {**legacy_rule("low_cost", {"low_cost_enabled": True, **settings}), "require_models": list(require_models)}
        start = len(self.fake.requests)
        try:
            return LowCostSelector(engine, rule).reconcile(engine.load_snapshot(), mode=mode)
        finally:
            assert_no_route_disables(self, self.fake.requests[start:])

    def test_lowest_applicable_rate_zero_override_and_stable_retention(self):
        self.fake.rates = {"7": 0, "8": .01}
        first = self.check()
        self.assertEqual(first["upstream_id"], 7)
        self.assertEqual(first["local_rate"], 0)
        self.fake.rates = {"7": 2, "8": .001}
        second = self.check()
        self.assertEqual(second["decision"], "retained")
        self.assertEqual(second["upstream_id"], 7)
        self.assertEqual(second["source_rate"], 2)
        self.assertEqual(first["local_group_id"], second["local_group_id"])
        self.assertEqual(len(self.fake.keys), 1)

    def test_selector_account_created_without_group_is_assigned(self):
        self.fake.ignore_account_groups_on_create = True
        result = self.check()
        self.assertEqual(result["status"], "active")
        self.assertEqual(self.fake.accounts[0]["group_ids"], [result["local_group_id"]])

    def test_sync_fixes_concurrency_of_selector_accounts_with_management_paused(self):
        first = self.check()
        account = next(row for row in self.fake.accounts if row["id"] == first["local_account_id"])
        self.assertEqual(account["concurrency"], 100)
        self.config.concurrency = 9
        self.check(low_cost_enabled=False)
        self.assertEqual(account["status"], "active")
        Synchronizer(self.config, State(self.config)).cycle()
        self.assertEqual(account["concurrency"], 9)

    def test_group_and_account_names_show_current_upstream(self):
        self.check()
        self.assertEqual(self.fake.local_groups[-1]["name"], "最低价 OpenAI（Alpha）")
        self.assertEqual(self.fake.accounts[0]["name"], "最低价 OpenAI（Alpha）")
        # A rename alone updates in place without a disable/enable cycle.
        self.fake.groups[0]["name"] = "Alpha-Pro"
        self.fake.requests.clear()
        renamed = self.check("health")
        self.assertEqual(renamed["decision"], "retained")
        self.assertEqual(self.fake.local_groups[-1]["name"], "最低价 OpenAI（Alpha-Pro）")
        self.assertEqual(self.fake.accounts[0]["name"], "最低价 OpenAI（Alpha-Pro）")
        self.assertFalse(any(body.get("status") == "inactive" or body.get("schedulable") is False
                             for _, _, body in self.fake.mutations() if isinstance(body, dict)))
        self.healthy = {8, 9}
        self.check("health")
        self.assertEqual(self.fake.local_groups[-1]["name"], "最低价 OpenAI（Bad）")
        long_name = self.check("health", low_cost_name="x" * 99)
        self.assertEqual(long_name["name"], "x" * 99)

    def test_health_failover_preserves_route_without_candidates_and_reuses_same_alias(self):
        first = self.check()
        self.assertEqual(first["upstream_id"], 7)
        self.healthy = {8, 9}
        second = self.check("health")
        self.assertEqual(second["upstream_id"], 8)
        self.assertEqual(second["local_group_id"], first["local_group_id"])
        self.assertEqual(len(self.fake.accounts), 1)
        self.healthy = set()
        off = self.check("health")
        self.assertEqual((off["status"], off["pending"], off["upstream_id"]), ("active", 1, 8))
        self.assertTrue(self.fake.accounts[0]["schedulable"])
        self.fake.keys[0]["name"] = "renamed"
        self.healthy = {7}
        recovered = self.check("health")
        self.assertEqual(recovered["upstream_id"], 7)
        self.assertEqual(recovered["local_group_id"], first["local_group_id"])
        self.assertTrue(self.fake.accounts[0]["schedulable"])
        self.assertEqual(len(self.fake.keys), 2)
        self.assertFalse(any(method == "DELETE" for method, _, _ in self.fake.requests))

    def test_only_ranking_check_replaces_healthy_current_outside_top_ten(self):
        first = self.check()
        for group_id in range(20, 30):
            self.fake.groups.append({"id": group_id, "name": f"Rank {group_id}", "platform": "openai",
                                     "status": "active", "rate_multiplier": .1 + (group_id - 20) / 100})
            self.fake.provider_overrides[group_id] = {"success_rates": {"1h": 1}}
        self.healthy = {group["id"] for group in self.fake.groups}
        retained = self.check("health")
        self.assertEqual(retained["upstream_id"], 7)
        self.assertGreater(retained["provider_rank"], 10)
        replaced = self.check("ranking")
        self.assertEqual(replaced["upstream_id"], 20)
        self.assertEqual(replaced["local_group_id"], first["local_group_id"])

    def test_outside_top_ten_keeps_route_while_replacement_waits_for_key(self):
        first = self.check()
        previous_groups, previous_accounts = copy.deepcopy(self.fake.local_groups), copy.deepcopy(self.fake.accounts)
        for group_id in range(20, 30):
            self.fake.groups.append({"id": group_id, "name": f"Rank {group_id}", "platform": "openai",
                                     "status": "active", "rate_multiplier": .1})
            self.fake.provider_overrides[group_id] = {"success_rates": {"1h": 1}}
        self.healthy = {group["id"] for group in self.fake.groups}
        self.fake.hourly_key_limit = True
        result = self.check("ranking")
        self.assertEqual(result["status"], "active")
        self.assertEqual(result["pending"], 1)
        self.assertEqual(result["upstream_id"], first["upstream_id"])
        self.assertEqual(self.fake.local_groups, previous_groups)
        self.assertEqual(self.fake.accounts, previous_accounts)
        self.assertEqual(len(self.fake.keys), 1)

    def test_detection_gate_and_regular_top_n_independence(self):
        self.fake.provider_overrides[7] = {"model_detection": {"status": "suspected"}}
        self.config.sync_limits = {"openai": 1}
        selected = self.check()
        self.assertEqual(selected["upstream_id"], 8)
        self.assertNotIn("7", State(self.config).data["groups"])
        self.assertEqual(self.fake.local_groups[-1]["model_allowlist"]["models"], test_sync.DECLARED)

    def test_exclude_keywords_skip_matching_names_case_insensitively(self):
        selected = self.check(low_cost_exclude_keywords=["ALP"])
        self.assertEqual(selected["upstream_id"], 8)
        reasons = {row["upstream_id"]: row["reason"] for row in selected["candidates"]}
        self.assertEqual(reasons[7], "keyword_excluded")
        self.assertFalse(next(row for row in selected["candidates"] if row["upstream_id"] == 7)["eligible"])

    def test_new_exclude_keyword_replaces_current_even_in_health_mode(self):
        first = self.check()
        self.assertEqual(first["upstream_id"], 7)
        replaced = self.check("health", low_cost_exclude_keywords=["alpha"])
        self.assertEqual(replaced["upstream_id"], 8)
        self.assertEqual(replaced["decision"], "replaced")
        self.assertEqual(replaced["local_group_id"], first["local_group_id"])
        self.assertEqual(len(self.fake.accounts), 1)

    def declare(self, group_id, *models):
        self.fake.provider_overrides.setdefault(group_id, {})["group_models"] = [{"model": model} for model in models]

    def test_required_models_skip_channels_missing_any_keyword(self):
        self.declare(7, "model-a", "model-b")  # the cheapest channel lacks model-c
        selected = self.check(require_models=["MODEL-A", "c"])
        self.assertEqual(selected["upstream_id"], 8)
        cheapest = next(row for row in selected["candidates"] if row["upstream_id"] == 7)
        self.assertEqual((cheapest["eligible"], cheapest["reason"], cheapest["missing_models"]),
                         (False, "required_models_missing", ["c"]))
        self.assertNotIn("missing_models", next(row for row in selected["candidates"] if row["upstream_id"] == 8))
        # Every keyword present: the cheapest channel qualifies again and wins the next ranking check.
        self.assertEqual(self.check(require_models=["model-a", "B"], low_cost_rank_tolerance=0)["upstream_id"], 7)

    def test_current_missing_a_required_model_switches_even_in_health_mode(self):
        first = self.check()
        self.assertEqual(first["upstream_id"], 7)
        self.declare(7, "model-a")
        replaced = self.check("health", require_models=["model-c"])
        self.assertEqual((replaced["upstream_id"], replaced["decision"], replaced["switch_reason"]),
                         (8, "replaced", "required_models_missing"))
        self.assertEqual(replaced["local_group_id"], first["local_group_id"])
        self.assertEqual(len(self.fake.accounts), 1)
        # No channel offers the model: the existing route stays as it is.
        self.fake.requests.clear()
        off = self.check("health", require_models=["model-z"])
        self.assertEqual((off["status"], off["pending"], off["reason"], off["upstream_id"]),
                         ("active", 1, "no_healthy_candidates", 8))
        self.assertTrue(self.fake.accounts[0]["schedulable"])
        self.assertEqual(self.fake.mutations(), [])

    def routed_models(self, result):
        group = next(row for row in self.fake.local_groups if row["id"] == result["local_group_id"])
        account = next(row for row in self.fake.accounts if row["id"] == result["local_account_id"])
        return group["model_allowlist"]["models"], sorted(account["credentials"]["model_mapping"])

    def test_failover_prefers_a_channel_keeping_every_current_model(self):
        self.fake.rates = {"7": .25, "8": .5, "9": .9}
        self.assertEqual(self.check()["upstream_id"], 7)
        self.declare(8, "model-a")  # the next-best channel lacks model-b and model-c
        self.healthy = {8, 9}
        with self.assertLogs("sub2api-sync", "INFO") as logs:
            moved = self.check("health")
        self.assertEqual((moved["upstream_id"], moved["switch_reason"], moved["coverage_preferred"]),
                         (9, "source_unavailable", True))
        self.assertNotIn("dropped_models", moved)
        self.assertIn("「Bad」#8 缺少当前模型 model-b、model-c，改选能保留更多当前模型的 「Unknown」#9", "\n".join(logs.output))
        lacking = next(row for row in moved["candidates"] if row["upstream_id"] == 8)
        self.assertEqual((lacking["eligible"], lacking["lacks_current"]), (True, ["model-b", "model-c"]))
        self.assertEqual(self.routed_models(moved), (test_sync.DECLARED, test_sync.DECLARED))
        # Only a channel lacking models is left: it is still used, and the dropped models are reported.
        self.healthy = {8}
        with self.assertLogs("sub2api-sync", "WARNING") as logs:
            narrowed = self.check("health")
        self.assertEqual((narrowed["upstream_id"], narrowed["dropped_models"]), (8, ["model-b", "model-c"]))
        self.assertIn("「Bad」#8 不提供当前分组的模型 model-b、model-c", "\n".join(logs.output))
        self.assertEqual(self.routed_models(narrowed), (["model-a"], ["model-a"]))

    def test_rank_drop_moves_only_to_better_ranked_channels_keeping_the_most_models(self):
        self.fake.rates = {"7": .5, "8": .6, "9": .7}
        self.assertEqual(self.check()["upstream_id"], 7)
        self.fake.rates = {"7": .9, "8": .6, "9": .7}  # 7 falls to third behind 8 and 9
        self.declare(8, "model-a")
        self.declare(9, "model-a", "model-b")
        switched = self.check(low_cost_rank_tolerance=1)
        # Neither better channel keeps every model; 9 lacks the fewest. Staying on 7 is not an option.
        self.assertEqual((switched["upstream_id"], switched["switch_reason"], switched["dropped_models"]),
                         (9, "rank_dropped", ["model-c"]))
        self.assertTrue(switched["coverage_preferred"])

    def test_current_channel_keeps_models_the_hall_briefly_leaves_out(self):
        first = self.check()
        self.declare(7, "model-a")  # model-b and model-c briefly missing from the hall
        self.fake.requests.clear()
        kept = self.check("health")
        self.assertEqual((kept["upstream_id"], kept["decision"]), (7, "retained"))
        self.assertEqual(kept["models"], test_sync.DECLARED)
        self.assertEqual(self.routed_models(kept), (test_sync.DECLARED, test_sync.DECLARED))
        self.assertEqual(self.fake.mutations(), [])
        self.assertEqual(set(State(self.config).data["low_cost:openai"]["model_missing_since"]), {"model-b", "model-c"})
        test_sync.SyncIntegrationTests.expire_missing_models(self, "low_cost:openai")
        expired = self.check("health")
        self.assertEqual(self.routed_models(expired), (["model-a"], ["model-a"]))
        self.assertNotIn("model_missing_since", State(self.config).data["low_cost:openai"])
        self.assertEqual(expired["local_group_id"], first["local_group_id"])

    def test_kept_route_without_candidates_gains_newly_declared_models(self):
        first = self.check()
        self.healthy = set()
        self.fake.model_health["model-d"] = "failed"  # newly declared by the routed channel
        off = self.check("health")
        self.assertEqual((off["reason"], off["upstream_id"]), ("no_healthy_candidates", 7))
        models = test_sync.DECLARED + ["model-d"]
        self.assertEqual(off["models"], models)
        self.assertEqual(self.routed_models(off), (models, models))
        account = next(row for row in self.fake.accounts if row["id"] == first["local_account_id"])
        self.assertEqual(account["credentials"]["api_key"], self.fake.keys[0]["key"])
        self.assertEqual(len(self.fake.keys), 1)

    def test_excluding_every_candidate_preserves_group(self):
        self.check()
        off = self.check(low_cost_exclude_keywords=["a", "u"])
        self.assertEqual((off["status"], off["pending"]), ("active", 1))
        self.assertEqual(off["reason"], "no_healthy_candidates")
        self.assertTrue(self.fake.accounts[0]["schedulable"])
        self.assertFalse(any(method == "DELETE" for method, _, _ in self.fake.requests))

    def test_configurable_candidate_top_n(self):
        self.fake.rates = {"7": .5, "8": .01}
        narrow = self.check(low_cost_top_n=1)
        self.assertEqual(narrow["upstream_id"], 7)
        self.assertEqual(narrow["top_n"], 1)
        self.assertEqual([row["upstream_id"] for row in narrow["candidates"]], [7])
        # Leaving a narrowed range replaces the channel on the next ranking check.
        widened = self.check(low_cost_top_n=3)
        self.assertEqual(widened["decision"], "retained")
        self.fake.rates = {"7": .5, "8": .01, "9": .3}
        self.healthy = {8, 9}
        moved = self.check("ranking", low_cost_top_n=2)
        self.assertEqual(moved["upstream_id"], 8)
        self.assertEqual(moved["local_group_id"], narrow["local_group_id"])

    def test_rank_drop_beyond_tolerance_switches_on_score_check(self):
        self.fake.rates = {"7": .5, "8": .6, "9": .7}
        first = self.check()
        self.assertEqual((first["upstream_id"], first["score_rank"]), (7, 1))
        self.fake.rates = {"7": .9, "8": .6, "9": .7}
        kept = self.check(low_cost_rank_tolerance=2)
        self.assertEqual((kept["decision"], kept["current_score_rank"]), ("retained", 3))
        switched = self.check(low_cost_rank_tolerance=1)
        self.assertEqual((switched["upstream_id"], switched["decision"], switched["switch_reason"]), (8, "replaced", "rank_dropped"))
        self.assertEqual(switched["local_group_id"], first["local_group_id"])
        self.assertEqual(len(self.fake.accounts), 1)

    def test_zero_tolerance_always_follows_the_top_score(self):
        self.fake.rates = {"7": .5, "8": .6}
        self.check()
        self.fake.rates = {"7": .61, "8": .6}
        self.assertEqual(self.check(low_cost_rank_tolerance=0)["upstream_id"], 8)

    def test_availability_check_ignores_rank_but_switches_when_unavailable(self):
        self.fake.rates = {"7": .5, "8": .6, "9": .7}
        self.check()
        self.fake.rates = {"7": .9, "8": .6, "9": .7}
        self.assertEqual(self.check("health", low_cost_rank_tolerance=0)["decision"], "retained")
        self.healthy = {8, 9}
        moved = self.check("health", low_cost_rank_tolerance=0)
        self.assertEqual((moved["upstream_id"], moved["switch_reason"]), (8, "source_unavailable"))

    def test_quality_can_outweigh_a_small_price_gap(self):
        review = {"review_expires_at": iso_after(), "popularity_expires_at": iso_after()}
        self.fake.rates = {"7": .10, "8": .11, "9": 5}
        self.fake.provider_overrides[7] = {"reputation": {**review, "stars": 2.5, "popularity_share": .001},
                                           "success_rates": {"1h": .85}, "avg_ttft_ms": 20000}
        self.fake.provider_overrides[8] = {"reputation": {**review, "stars": 4.8, "popularity_share": .12},
                                           "success_rates": {"1h": 1}, "avg_ttft_ms": 8000,
                                           "runtime_cache_1h": {"ready": True, "stale": False, "cache_hit_rate": .95}}
        chosen = self.check()
        self.assertEqual(chosen["upstream_id"], 8)
        price_only = {**{f"low_cost_weight_{key}": 0 for key in DEFAULT_WEIGHTS}, "low_cost_weight_price": 100}
        cheapest = self.check(low_cost_rank_tolerance=0, **price_only)
        self.assertEqual(cheapest["upstream_id"], 7)

    def test_stale_or_incomplete_snapshots_never_mutate(self):
        self.check()
        self.fake.requests.clear()
        self.fake.stale = True
        with patch("sync_sub2api.time.sleep") as sleep:
            with self.assertRaises(SyncError):
                self.check("health")
        requests = [path for _, path, _ in self.fake.requests if path == "/up/api/v2/public/providers"]
        self.assertEqual(len(requests), 4)
        self.assertEqual(sleep.call_args_list, [call(5), call(10), call(20)])
        self.assertEqual(self.fake.mutations(), [])

    def test_stale_snapshot_retry_recovers_low_cost_check(self):
        current = self.check()
        self.fake.requests.clear()
        fresh = self.fake.providers()
        with patch.object(self.fake, "providers", side_effect=[{**fresh, "stale": True}, fresh]) as fetch:
            with patch("sync_sub2api.time.sleep") as sleep:
                result = self.check("health")
        self.assertEqual(fetch.call_count, 2)
        sleep.assert_called_once_with(5)
        self.assertEqual(result["status"], "active")
        self.assertEqual(result["upstream_id"], current["upstream_id"])
        self.assertEqual(result["local_group_id"], current["local_group_id"])
        self.assertEqual(self.fake.mutations(), [])

    def test_lowest_group_key_is_reused_by_normal_sync(self):
        self.check()
        Synchronizer(self.config, State(self.config)).cycle()
        self.assertEqual(len(self.fake.keys), 3)
        self.assertEqual(len(self.fake.accounts), 4)
        self.assertEqual(self.fake.local_groups[0]["name"], "Manual")

    def test_key_limit_keeps_previous_route_and_switches_later(self):
        self.check()
        self.healthy = {8}
        self.fake.hourly_key_limit = True
        result = self.check("health")
        self.assertEqual(result["pending"], 1)
        self.assertEqual((result["status"], result["upstream_id"]), ("active", 7))
        self.assertEqual(len(self.fake.keys), 1)
        self.fake.hourly_key_limit = False
        result = self.check("health")
        self.assertEqual(result["status"], "active")
        self.assertEqual(result["upstream_id"], 8)

    def test_pausing_account_sync_preserves_alias_and_route(self):
        self.check()
        self.config.sync_limits = {"gemini": 0}
        self.assertEqual(self.check("health")["status"], "active")
        self.config.sync_accounts = False
        result = self.check("health")
        self.assertEqual((result["status"], result["decision"]), ("active", "paused"))
        self.assertEqual(self.fake.local_groups[0]["status"], "active")
        self.assertEqual(len(self.fake.keys), 1)

    def test_marker_tamper_stops_before_writes(self):
        self.check()
        self.fake.local_groups[-1]["description"] = "manual ownership"
        self.fake.requests.clear()
        with self.assertRaises(SyncError):
            self.check()
        self.assertEqual(self.fake.mutations(), [])

    def test_repeat_without_changes_makes_no_mutations(self):
        self.check()
        self.fake.requests.clear()
        self.check()
        self.assertEqual(self.fake.mutations(), [])

    def test_creation_limit_fails_over_using_another_retained_key(self):
        self.healthy = {9}
        self.check()
        self.healthy = {8}
        self.check("health")
        self.healthy = {7, 9}
        self.fake.hourly_key_limit = True
        result = self.check("health")
        self.assertEqual(result["upstream_id"], 9)
        self.assertEqual(result["decision"], "fallback_existing_key")
        self.assertEqual(result["status"], "active")
        self.assertEqual(len(self.fake.keys), 2)

    def test_failed_account_update_preserves_route_and_recovers_without_new_alias(self):
        first = self.check()
        previous_groups, previous_accounts = copy.deepcopy(self.fake.local_groups), copy.deepcopy(self.fake.accounts)
        self.fake.rates["7"] = .3
        engine = Synchronizer(self.config, State(self.config))
        original = engine.target.request

        def reject_account_update(method, path, *args, **kwargs):
            if method == "PUT" and path.startswith("/admin/accounts/"):
                raise SyncError("Simulated rejected credentials update")
            return original(method, path, *args, **kwargs)

        with patch.object(engine.target, "request", side_effect=reject_account_update):
            selector = LowCostSelector(engine, legacy_rule("low_cost", {"low_cost_enabled": True}))
            with self.assertRaises(SyncError):
                selector.reconcile(engine.load_snapshot(), mode="health")
        self.assertEqual(self.fake.local_groups, previous_groups)
        self.assertEqual(self.fake.accounts, previous_accounts)
        assert_no_route_disables(self, self.fake.requests)
        recovered = self.check("health")
        self.assertEqual(recovered["status"], "active")
        self.assertEqual(recovered["local_group_id"], first["local_group_id"])
        self.assertEqual(len(self.fake.keys), 1)

    def test_key_count_limit_can_fail_over_to_an_existing_key(self):
        self.healthy = {9}
        self.check()
        self.healthy = {8}
        first = self.check("health")
        self.healthy = {7, 9}
        self.fake.key_count_limit = True
        result = self.check("health")
        self.assertEqual(result["upstream_id"], 9)
        self.assertEqual(result["decision"], "fallback_existing_key")
        self.assertEqual(result["local_group_id"], first["local_group_id"])
        self.assertEqual(result["status"], "active")
        self.assertEqual(len(self.fake.keys), 2)

    def test_key_count_limit_without_fallback_preserves_current_route(self):
        self.healthy = {8}
        first = self.check()
        previous = copy.deepcopy((self.fake.local_groups, self.fake.accounts, self.fake.keys))
        self.healthy = {7}
        self.fake.key_count_limit = True
        result = self.check("health")
        self.assertEqual(result["pending"], 1)
        self.assertEqual(result["status"], "active")
        self.assertEqual(result["local_group_id"], first["local_group_id"])
        self.assertEqual((self.fake.local_groups, self.fake.accounts, self.fake.keys), previous)

    def test_kept_route_without_candidates_bills_at_the_current_upstream_rate(self):
        first = self.check()
        self.assertEqual((first["upstream_id"], first["local_rate"]), (7, .25))
        group = next(row for row in self.fake.local_groups if row["id"] == first["local_group_id"])
        account = next(row for row in self.fake.accounts if row["id"] == first["local_account_id"])
        routes = copy.deepcopy((group["model_allowlist"], group["status"], account["credentials"], account["group_ids"]))
        self.healthy = set()
        self.fake.rates["7"] = .5
        self.fake.requests.clear()
        result = self.check("health")
        self.assertEqual((result["reason"], result["upstream_id"]), ("no_healthy_candidates", 7))
        self.assertEqual((result["local_rate"], result["source_rate"]), (.5, .5))
        self.assertEqual((group["rate_multiplier"], account["rate_multiplier"]), (.5, .5))
        self.assertEqual((group["model_allowlist"], group["status"], account["credentials"], account["group_ids"]), routes)
        self.assertEqual([sorted(body) for _, _, body in self.fake.mutations()], [["rate_multiplier"], ["rate_multiplier"]])
        # Paused management keeps its hands off entirely.
        self.fake.rates["7"] = .75
        self.fake.requests.clear()
        self.check("health", low_cost_enabled=False)
        self.assertEqual(group["rate_multiplier"], .5)
        self.assertEqual(self.fake.mutations(), [])

    def test_route_waiting_for_a_key_still_follows_upstream_billing(self):
        self.healthy = {8}
        first = self.check()
        group = next(row for row in self.fake.local_groups if row["id"] == first["local_group_id"])
        self.healthy = {7}
        self.fake.key_count_limit = True
        self.fake.rates["8"] = 3
        result = self.check("health")
        self.assertEqual((result["reason"], result["upstream_id"], result["local_rate"]), ("pending_upstream_key", 8, 3))
        self.assertEqual(group["rate_multiplier"], 3)

    def test_preferred_route_migrates_while_waiting_for_a_key_or_when_channel_is_missing(self):
        original = self.config.upstream_base
        self.healthy = {8}
        first = self.check()
        self.assertEqual(first["upstream_id"], 8)
        account = next(row for row in self.fake.accounts if row["id"] == first["local_account_id"])
        original_credentials = copy.deepcopy(account["credentials"])
        original_keys = copy.deepcopy(self.fake.keys)
        self.healthy = {7}
        self.fake.key_count_limit = True
        self.config = replace(self.config, upstream_base=original + "-v2", upstream_identity_base=original)
        self.fake.requests.clear()

        pending = self.check("health")

        self.assertEqual((pending["reason"], pending["upstream_id"], pending["errors"]), ("pending_upstream_key", 8, []))
        self.assertEqual(account["credentials"], {**original_credentials, "base_url": self.config.upstream_base})
        self.assertTrue(any(method == "POST" and path == "/up-v2/api/v1/keys" for method, path, _ in self.fake.requests))
        self.assertEqual(self.fake.keys, original_keys)

        self.healthy.clear()
        self.fake.groups = [row for row in self.fake.groups if row["id"] != 8]
        self.config = replace(self.config, upstream_base=original + "-v3")
        self.fake.requests.clear()
        no_candidates = self.check("health")

        self.assertEqual((no_candidates["decision"], no_candidates["upstream_id"], no_candidates["errors"]),
                         ("no_candidates", 8, []))
        self.assertEqual((no_candidates["local_group_id"], no_candidates["local_account_id"]),
                         (first["local_group_id"], first["local_account_id"]))
        self.assertEqual(account["credentials"], {**original_credentials, "base_url": self.config.upstream_base})
        self.assertEqual(self.fake.keys, original_keys)
        self.assertFalse(any(path.startswith("/up-v3/") for _, path, _ in self.fake.mutations()))

    def test_preferred_endpoint_enforcement_rejects_ambiguous_markers_and_bindings(self):
        self.check()
        original = self.config.upstream_base
        config = replace(self.config, upstream_base=original + "-v2", upstream_identity_base=original)
        engine = Synchronizer(config, State(config))
        mapping = engine.state.data["low_cost:openai"]
        group = next(row for row in engine.target.list_all("/admin/groups") if row["id"] == mapping["local_group_id"])
        account = engine.target.list_all("/admin/accounts")[0]
        other_group = {**group, "id": group["id"] + 100}
        other_account = {**account, "id": account["id"] + 100, "status": "inactive", "schedulable": False}
        cases = (
            ("duplicate group", [group, other_group], [account], {}),
            ("duplicate inactive account", [group], [account, other_account], {}),
            ("wrong recorded group", [group], [account], {"local_group_id": other_group["id"]}),
            ("wrong recorded account", [group], [account], {"local_account_id": other_account["id"]}),
            ("group not bound", [group], [{**account, "group_ids": [other_group["id"]]}], {}),
            ("no source group ID", [], [account], {"upstream_id": None}),
        )
        self.fake.requests.clear()
        with patch.object(engine, "refresh_account_base_url", wraps=engine.refresh_account_base_url) as refresh:
            for case, groups, accounts, overrides in cases:
                with self.subTest(case=case), self.assertLogs("sub2api-sync", "WARNING"):
                    engine.state.data["low_cost:openai"] = {**mapping, **overrides}
                    report = {"actions": [], "warnings": [], "errors": []}
                    engine._enforce_upstream_base(groups, accounts, report)
                    self.assertEqual(report["errors"], [])
                    self.assertEqual(report["actions"], [])
                    self.assertEqual([entry["account_id"] for entry in report["warnings"]], [account["id"]])
            refresh.assert_not_called()
        self.assertEqual(self.fake.mutations(), [])

    def test_failed_key_read_during_failover_preserves_route(self):
        first = self.check()
        previous_groups, previous_accounts = copy.deepcopy(self.fake.local_groups), copy.deepcopy(self.fake.accounts)
        self.fake.healthy_group_ids = {8}
        self.fake.requests.clear()
        engine = Synchronizer(self.config, State(self.config))
        with patch.object(engine, "_get_key", side_effect=SyncError("Key read failed")):
            selector = LowCostSelector(engine, legacy_rule("low_cost", {"low_cost_enabled": True}))
            with self.assertRaisesRegex(SyncError, "Key read failed"):
                selector.reconcile(engine.load_snapshot(), mode="health")
        self.assertEqual(self.fake.mutations(), [])
        self.assertEqual(self.fake.local_groups, previous_groups)
        self.assertEqual(self.fake.accounts, previous_accounts)
        self.assertEqual(State(self.config).data["low_cost:openai"]["upstream_id"], first["upstream_id"])

    def test_initial_check_without_candidates_creates_no_empty_group(self):
        self.healthy = set()
        result = self.check()
        self.assertEqual((result["status"], result["pending"]), ("pending", 1))
        self.assertNotIn("local_group_id", result)
        self.assertEqual(self.fake.mutations(), [])

    def test_failed_group_update_keeps_resources_active_and_recovers(self):
        first = self.check()
        self.fake.rates["7"] = .3
        engine = Synchronizer(self.config, State(self.config))
        original = engine.target.request

        def reject_group_update(method, path, *args, **kwargs):
            if method == "PUT" and path.startswith("/admin/groups/"):
                raise SyncError("Group update failed")
            return original(method, path, *args, **kwargs)

        with patch.object(engine.target, "request", side_effect=reject_group_update):
            selector = LowCostSelector(engine, legacy_rule("low_cost", {"low_cost_enabled": True}))
            with self.assertRaisesRegex(SyncError, "Group update failed"):
                selector.reconcile(engine.load_snapshot(), mode="health")
        self.assertEqual(self.fake.local_groups[-1]["status"], "active")
        self.assertEqual(self.fake.accounts[0]["status"], "active")
        self.assertTrue(self.fake.accounts[0]["schedulable"])
        assert_no_route_disables(self, self.fake.requests)
        recovered = self.check("health")
        self.assertEqual(recovered["local_group_id"], first["local_group_id"])
        self.assertEqual((recovered["source_rate"], self.fake.local_groups[-1]["rate_multiplier"]), (.3, .3))

    def test_failed_group_update_does_not_revert_the_written_key_on_domain_migration(self):
        self.healthy = {7}
        first = self.check()
        account = self.fake.accounts[0]
        first_key = account["credentials"]["api_key"]
        self.fake.healthy_group_ids = {8}
        engine = Synchronizer(self.config, State(self.config))
        request = engine.target.request

        def reject_group_update(method, path, *args, **kwargs):
            if method == "PUT" and path == f"/admin/groups/{first['local_group_id']}":
                key = next(key for key in self.fake.keys if key["group_id"] == 8)
                mapping = State(self.config).data["low_cost:openai"]
                self.assertEqual(mapping["upstream_id"], 8)
                self.assertEqual(mapping["local_account_id"], account["id"])
                self.assertEqual(mapping["key_digest"], hashlib.sha256(key["key"].encode()).hexdigest())
                self.assertEqual(account["credentials"]["api_key"], key["key"])
                self.assertNotEqual(key["key"], first_key)
                raise SyncError("Group update failed")
            return request(method, path, *args, **kwargs)

        with patch.object(engine.target, "request", side_effect=reject_group_update):
            selector = LowCostSelector(engine, legacy_rule("low_cost", {"low_cost_enabled": True}))
            with self.assertRaisesRegex(SyncError, "Group update failed"):
                selector.reconcile(engine.load_snapshot(), mode="health")
        group = next(row for row in self.fake.local_groups if row["id"] == first["local_group_id"])
        self.assertIn("上游分组 #7", group["description"])
        written_credentials = copy.deepcopy(account["credentials"])
        original = self.config.upstream_base
        self.config = replace(self.config, upstream_base=original + "-v2", upstream_identity_base=original)
        self.healthy.clear()
        self.fake.requests.clear()

        migrated = self.check("health")

        self.assertEqual((migrated["decision"], migrated["upstream_id"], migrated["errors"]), ("no_candidates", 8, []))
        self.assertEqual(account["credentials"], {**written_credentials, "base_url": self.config.upstream_base})
        credential_writes = [(method, path, body) for method, path, body in self.fake.mutations()
                             if isinstance(body, dict) and "credentials" in body]
        self.assertEqual(credential_writes, [
            ("PUT", f"/down/api/v1/admin/accounts/{account['id']}", {"credentials": account["credentials"]})])
        self.assertFalse(any(path.startswith("/up-v2/") for _, path, _ in self.fake.mutations()))

    def test_failed_initial_binding_keeps_resources_and_repairs_on_retry(self):
        self.fake.ignore_account_groups_on_create = True
        engine = Synchronizer(self.config, State(self.config))
        original = engine.target.request

        def reject_binding(method, path, payload=None, **kwargs):
            if method == "PUT" and path.startswith("/admin/accounts/") and "group_ids" in (payload or {}):
                raise SyncError("Binding update failed")
            return original(method, path, payload, **kwargs)

        with patch.object(engine.target, "request", side_effect=reject_binding):
            selector = LowCostSelector(engine, legacy_rule("low_cost", {"low_cost_enabled": True}))
            with self.assertRaisesRegex(SyncError, "Binding update failed"):
                selector.reconcile(engine.load_snapshot(), mode="ranking")
        group_id = self.fake.local_groups[-1]["id"]
        self.assertEqual(self.fake.local_groups[-1]["status"], "active")
        self.assertEqual(self.fake.accounts[0]["status"], "active")
        assert_no_route_disables(self, self.fake.requests)
        recovered = self.check()
        self.assertEqual(recovered["local_group_id"], group_id)
        self.assertEqual(self.fake.accounts[0]["group_ids"], [group_id])
        self.assertEqual(len(self.fake.accounts), 1)


if __name__ == "__main__":
    unittest.main()


class BestSourceTests(unittest.TestCase):
    setUp = test_sync.SyncIntegrationTests.setUp
    tearDown = test_sync.SyncIntegrationTests.tearDown

    def check(self, selector=BestSourceSelector, require_models=(), **settings):
        engine = Synchronizer(self.config, State(self.config))
        self.fake.healthy_group_ids = getattr(self, "healthy", {7, 8, 9})
        options = {"best_source_enabled": True, "low_cost_enabled": True, **settings}
        rule = {**legacy_rule(selector.strategy, options), "require_models": list(require_models)}
        start = len(self.fake.requests)
        try:
            return selector(engine, rule).reconcile(engine.load_snapshot(), mode="ranking")
        finally:
            assert_no_route_disables(self, self.fake.requests[start:])

    def test_pending_probe_refresh_is_quiet_and_keeps_both_strategies_routes(self):
        for selector in (LowCostSelector, BestSourceSelector):
            with self.subTest(strategy=selector.strategy):
                self.fake.provider_overrides.clear()
                first = self.check(selector)
                for group in self.fake.groups:
                    self.fake.provider_overrides[group["id"]] = {"availability_unknown": True,
                                                                 "probe_expires_at": iso_after(-30)}
                self.fake.provider_overrides[9] = {"detections_enabled": False, "probe_state": "disabled"}
                before = copy.deepcopy((self.fake.local_groups, self.fake.accounts, self.fake.keys))
                self.fake.requests.clear()
                with patch("sync_sub2api.time.sleep") as sleep, self.assertLogs("sub2api-sync", "INFO") as logs:
                    waiting = self.check(selector)
                self.assertEqual(sleep.call_args_list, [call(5), call(10), call(20)])
                self.assertEqual((waiting["reason"], waiting["pending"]), ("probe_refresh_pending", 1))
                self.assertEqual((waiting["upstream_id"], waiting["status"]), (first["upstream_id"], "active"))
                self.assertEqual(waiting["local_group_id"], first["local_group_id"])
                self.assertTrue(all(record.levelno == logging.INFO for record in logs.records))
                self.assertEqual(self.fake.mutations(), [])
                self.assertEqual((self.fake.local_groups, self.fake.accounts, self.fake.keys), before)
                self.fake.provider_overrides.clear()
                with patch("sync_sub2api.time.sleep") as sleep:
                    recovered = self.check(selector)
                sleep.assert_not_called()
                self.assertEqual((recovered["decision"], recovered["reason"]), ("retained", "healthy_models"))
                self.assertEqual(recovered["local_group_id"], first["local_group_id"])

    def test_unhealthy_models_still_warn_without_probe_refresh_retries(self):
        self.healthy = set()
        for selector in (LowCostSelector, BestSourceSelector):
            with self.subTest(strategy=selector.strategy):
                with patch("sync_sub2api.time.sleep") as sleep, self.assertLogs("sub2api-sync", "WARNING") as logs:
                    result = self.check(selector)
                sleep.assert_not_called()
                self.assertEqual(result["reason"], "no_healthy_candidates")
                self.assertTrue(any("暂无符合检测条件" in record.getMessage() for record in logs.records))

    def test_required_models_fall_through_to_the_next_rank(self):
        first = self.check()
        self.assertEqual(first["upstream_id"], 7)
        self.fake.provider_overrides[7] = {"group_models": [{"model": "model-a"}]}
        moved = self.check(require_models=["model-b"])
        self.assertEqual((moved["upstream_id"], moved["switch_reason"]), (8, "required_models_missing"))
        self.assertEqual(moved["local_group_id"], first["local_group_id"])
        lacking = next(row for row in moved["candidates"] if row["upstream_id"] == 7)
        self.assertEqual((lacking["eligible"], lacking["reason"], lacking["missing_models"]),
                         (False, "required_models_missing", ["model-b"]))
        self.assertEqual(self.fake.local_groups[-1]["model_allowlist"]["models"], test_sync.DECLARED)

    def test_selects_default_first_and_keeps_it_inside_top_k(self):
        first = self.check()
        self.assertEqual((first["upstream_id"], first["provider_rank"], first["decision"]), (7, 1, "selected"))
        self.assertIn("[sub2api-bestsource:", self.fake.local_groups[-1]["description"])
        self.fake.provider_overrides[9] = {"success_rates": {"1h": 1}}  # 9 overtakes 7 in the default order
        kept = self.check(best_source_keep_top=10)
        self.assertEqual((kept["upstream_id"], kept["decision"], kept["current_provider_rank"]), (7, "retained", 2))
        moved = self.check(best_source_keep_top=1)
        self.assertEqual((moved["upstream_id"], moved["switch_reason"]), (9, "outside_top_ten"))
        self.assertEqual(moved["local_group_id"], first["local_group_id"])
        self.assertEqual(len(self.fake.accounts), 1)

    def test_switches_immediately_when_current_is_unavailable(self):
        self.assertEqual(self.check()["upstream_id"], 7)
        self.healthy = {8, 9}
        moved = self.check()
        self.assertEqual((moved["upstream_id"], moved["switch_reason"]), (8, "source_unavailable"))
        self.healthy = set()
        off = self.check()
        self.assertEqual((off["status"], off["reason"], off["pending"]), ("active", "no_healthy_candidates", 1))
        self.assertEqual(off["upstream_id"], moved["upstream_id"])
        self.assertFalse(any(method == "DELETE" for method, _, _ in self.fake.requests))

    def test_switch_skips_a_higher_rank_that_lacks_current_models(self):
        self.assertEqual(self.check()["upstream_id"], 7)
        self.fake.provider_overrides[8] = {"group_models": [{"model": "model-a"}]}
        self.healthy = {8, 9}
        moved = self.check()
        self.assertEqual((moved["upstream_id"], moved["switch_reason"], moved["coverage_preferred"]),
                         (9, "source_unavailable", True))
        self.assertEqual(self.fake.local_groups[-1]["model_allowlist"]["models"], test_sync.DECLARED)

    def test_skips_unavailable_first_place_when_selecting(self):
        self.healthy = {8, 9}
        self.assertEqual(self.check()["upstream_id"], 8)

    def test_coexists_with_low_cost_group_and_shares_upstream_key(self):
        best = self.check()
        cheap = self.check(LowCostSelector)
        self.assertEqual(best["upstream_id"], cheap["upstream_id"])
        self.assertNotEqual(best["local_group_id"], cheap["local_group_id"])
        self.assertEqual(len(self.fake.accounts), 2)
        self.assertEqual(len(self.fake.keys), 1)

    def test_rule_for_another_platform_owns_its_own_group_and_account(self):
        self.fake.groups[1]["platform"] = "deepseek"
        engine = Synchronizer(self.config, State(self.config))
        self.fake.healthy_group_ids = {7, 8, 9}
        deepseek = BestSourceSelector(engine, new_rule("best_source", "deepseek", enabled=True))
        result = deepseek.reconcile(engine.load_snapshot(), mode="ranking")
        self.assertEqual((result["upstream_id"], result["platform"], result["label"]), (8, "deepseek", "最优源站 DeepSeek"))
        group = next(row for row in self.fake.local_groups if row["id"] == result["local_group_id"])
        self.assertEqual(group["platform"], "deepseek")
        self.assertIn(f"[sub2api-bestsource:{engine.source_id}:deepseek]", group["description"])
        self.assertEqual(self.fake.accounts[0]["platform"], "deepseek")
        openai = self.check()
        self.assertEqual(openai["upstream_id"], 7)
        self.assertNotEqual(openai["local_group_id"], result["local_group_id"])
        self.assertTrue({"best_source:deepseek", "best_source:openai"} <= set(State(self.config).data))

    def test_state_from_fixed_openai_groups_moves_under_rule_key(self):
        first = self.check()
        state = State(self.config)
        state.data["best_source"] = state.data.pop("best_source:openai")
        state.save()
        again = self.check()
        self.assertEqual(again["local_group_id"], first["local_group_id"])
        self.assertEqual(again["decision"], "retained")
        data = State(self.config).data
        self.assertNotIn("best_source", data)
        self.assertEqual(data["best_source:openai"]["local_group_id"], first["local_group_id"])
        self.assertEqual(len(self.fake.keys), 1)

    def test_preferred_group_prices_follow_the_hall_without_stopping_routing(self):
        self.config.price_sync_platforms = {"openai"}
        self.fake.model_prices = {"model-a": {"input_per_million": 1, "output_per_million": 4}}
        first = self.check()
        group = next(row for row in self.fake.local_groups if row["id"] == first["local_group_id"])
        self.assertEqual(group["model_pricing"][0]["input_price"], 1e-6)
        self.fake.model_prices["model-a"]["input_per_million"] = 2
        self.fake.requests.clear()
        again = self.check()
        self.assertEqual(again["decision"], "retained")
        self.assertEqual(group["model_pricing"][0]["input_price"], 2e-6)
        self.assertFalse(any(body.get("status") == "inactive" or body.get("schedulable") is False
                             for _, _, body in self.fake.mutations()))
        self.config.price_sync_platforms = set()
        self.check()
        self.assertFalse(group["model_pricing"])

    def test_preferred_group_description_shows_hall_stats_without_stopping_routing(self):
        first = self.check()
        group = next(row for row in self.fake.local_groups if row["id"] == first["local_group_id"])
        self.assertNotIn("供应商大厅", group["description"])  # nothing measured yet
        self.fake.provider_overrides.setdefault(first["upstream_id"], {}).update(user_latency_ms=2500, summary_tps=41)
        self.fake.requests.clear()
        again = self.check()
        self.assertEqual(again["decision"], "retained")
        self.assertTrue(group["description"].endswith("\n供应商大厅 1h：延迟 2.5s · 缓存 — · TPS 41 · 成功率 —"))
        self.assertFalse(any(body.get("status") == "inactive" or body.get("schedulable") is False
                             for _, _, body in self.fake.mutations()))

    def test_pausing_selector_preserves_routing(self):
        self.check()
        self.fake.requests.clear()
        off = self.check(best_source_enabled=False)
        self.assertEqual((off["status"], off["reason"], off["decision"]), ("active", "selector_disabled", "paused"))
        self.assertTrue(self.fake.accounts[0]["schedulable"])
        self.assertEqual(self.fake.mutations(), [])


class ScoringTests(unittest.TestCase):
    now = datetime(2026, 11, 11, tzinfo=timezone.utc)

    def test_missing_measurements_are_neutral(self):
        scores = score_candidates([(1, .1, {}), (2, .1, {})], DEFAULT_WEIGHTS, self.now)
        self.assertEqual(scores[1]["score"], scores[2]["score"])
        parts = scores[1]["parts"]
        self.assertEqual(parts["price"], 1)
        self.assertEqual({parts[key] for key in ("rating", "popularity", "cache", "latency", "success")}, {.5})

    def test_free_channel_does_not_zero_other_price_scores(self):
        scores = score_candidates([(1, 0, {}), (2, .01, {})], {**dict.fromkeys(DEFAULT_WEIGHTS, 0), "price": 1}, self.now)
        self.assertEqual(scores[1]["parts"]["price"], 1)
        self.assertEqual(scores[2]["parts"]["price"], .5)

    def test_expired_reputation_and_stale_cache_are_ignored(self):
        item = {"reputation": {"stars": 5, "review_expires_at": "2026-11-10T00:00:00Z", "popularity_share": .5,
                               "popularity_expires_at": "2026-11-10T00:00:00Z"},
                "runtime_cache_1h": {"ready": True, "stale": True, "cache_hit_rate": 1}}
        metrics = score_candidates([(1, .1, item)], DEFAULT_WEIGHTS, self.now)[1]["metrics"]
        self.assertIsNone(metrics["stars"])
        self.assertIsNone(metrics["popularity"])
        self.assertIsNone(metrics["cache_hit_rate"])
