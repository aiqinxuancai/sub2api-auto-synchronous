"""HTTP integration tests: lifecycle, health filtering, auth and repeatability."""

import copy
import hashlib
import json
import logging
import tempfile
import threading
import unittest
from datetime import datetime, timedelta, timezone
from dataclasses import replace
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit
from unittest.mock import call, patch

from sync_sub2api import (MODEL_RETENTION_SECONDS, PROGRESS, APIError, Client, Config, State, SyncError, Synchronizer,
                          changed_fields, ensure_account_binding, hall_model_pricing, hall_stats, select_usable, stats_text)


DECLARED = ["model-a", "model-b", "model-c"]  # FakeSites' group models; only model-a is healthy by default


def iso_after(seconds=300):
    return (datetime.now(timezone.utc) + timedelta(seconds=seconds)).isoformat()


class FakeSites:
    upstream_prefixes = ("/up", "/up-v2", "/up-v3")
    target_prefixes = ("/down", "/down-lan", "/down-lan2")

    def __init__(self):
        self.groups = [
            {"id": 7, "name": "Alpha", "platform": "openai", "status": "active",
             "rate_multiplier": 1.5},
            {"id": 8, "name": "Bad", "platform": "openai", "status": "active",
             "rate_multiplier": 1.0},
            {"id": 9, "name": "Unknown", "platform": "openai", "status": "active",
             "rate_multiplier": 1.0},
        ]
        self.rates = {"7": 0.25}
        self.health = "healthy"
        self.model_health = {"model-a": "healthy", "model-b": "failed", "model-c": "insufficient"}
        self.expired = False
        self.stale = False
        self.incomplete = False
        self.fail_rates = False
        self.key_limit = False
        self.hourly_key_limit = False
        self.key_count_limit = False
        self.healthy_group_ids = {7}
        self.transient_key_limits = 0
        self.deny_groups = False
        self.deny_accounts = False
        self.ignore_account_groups_on_create = False
        self.ignore_schedulable = False
        self.keys = []
        self.local_groups = [{"id": 1, "name": "Manual", "description": "unrelated",
                              "platform": "openai", "status": "active", "rate_multiplier": 9}]
        self.accounts = []
        self.requests = []
        self.logins = 0
        self.refreshes = 0
        self.provider_overrides = {}
        self.model_prices = {}  # model -> hall price (USD per 1M tokens)

    def providers(self):
        items = []
        for group in self.groups:
            cards = [{"model": model, "health": health if group["id"] in self.healthy_group_ids else "failed",
                      "probe_state": "enabled", "health_expires_at": iso_after(-30 if self.expired else 300)}
                     for model, health in self.model_health.items()]
            if group["id"] in self.healthy_group_ids and self.health != "healthy":
                for card in cards:
                    card["health"] = self.health
            items.append({"group_id": group["id"], "platform": group["platform"], "visible_in_hall": True,
                          "rate_multiplier": group["rate_multiplier"],
                          "available": group["id"] == 7, "probe_state": "enabled",
                          "detections_enabled": True, "probe_expires_at": iso_after(),
                          "group_models": [{"model": model, **({"price": self.model_prices[model]}
                                                                if model in self.model_prices else {})}
                                           for model in self.model_health],
                          "model_cards": cards, "model_detection": {"applicable": True, "status": "passed",
                              "stage_enabled": {"detection": True, "text": False},
                              "stages": {"detection": {"state": "completed"}}},
                          **self.provider_overrides.get(group["id"], {})})
        return {"items": items, "total": len(items) + int(self.incomplete),
                "generated_at": iso_after(-1), "stale": self.stale}

    @classmethod
    def canonical_path(cls, path):
        prefix, _, suffix = path[1:].partition("/")
        if "/" + prefix in cls.upstream_prefixes:
            return "/up/" + suffix
        if "/" + prefix in cls.target_prefixes:
            return "/down/" + suffix
        return path

    def error_reason(self, status, raw_path):
        path = self.canonical_path(urlsplit(raw_path).path)
        if status == 429 and self.hourly_key_limit:
            return "API_KEY_CREATE_RATE_LIMITED"
        if status == 403 and self.key_count_limit and path == "/up/api/v1/keys":
            return "API_KEY_COUNT_EXCEEDED"
        if status == 409 and (path == "/down/api/v1/admin/groups" or path.startswith("/down/api/v1/admin/groups/")):
            return "GROUP_EXISTS"
        return None

    def handle(self, method, raw_path, headers, body):
        parsed = urlsplit(raw_path)
        path, query = self.canonical_path(parsed.path), parse_qs(parsed.query)
        self.requests.append((method, parsed.path, copy.deepcopy(body)))
        if path == "/up/api/v1/auth/login":
            self.logins += 1
            return 200, {"access_token": "up-token", "refresh_token": "up-refresh", "expires_in": 3600}
        if path == "/up/api/v1/auth/refresh":
            self.refreshes += 1
            return 200, {"access_token": "up-token", "refresh_token": "rotated-refresh", "expires_in": 3600}
        if path.startswith("/up/") and headers.get("Authorization") != "Bearer up-token":
            return 401, None
        if path.startswith("/down/") and headers.get("x-api-key") != "test-admin-key":
            return 401, None
        if path == "/up/api/v1/groups/available":
            return 200, self.groups
        if path == "/up/api/v1/groups/rates":
            return (503, None) if self.fail_rates else (200, self.rates)
        if path == "/up/api/v2/public/providers":
            return 200, self.providers()
        if path == "/down/api/v1/admin/groups/sort-order" and method == "PUT":
            for update in body["updates"]:
                row = next(item for item in self.local_groups if item["id"] == update["id"])
                row["sort_order"] = update["sort_order"]
            return 200, {"message": "updated"}
        if path.startswith("/down/api/v1/admin/accounts/") and path.endswith("/schedulable"):
            item_id = int(path.split("/")[-2])
            row = next(item for item in self.accounts if item["id"] == item_id)
            if not self.ignore_schedulable:
                row["schedulable"] = body["schedulable"]
            return 200, copy.deepcopy(row)
        collections = {
            "/up/api/v1/keys": self.keys,
            "/down/api/v1/admin/groups": self.local_groups,
            "/down/api/v1/admin/accounts": self.accounts,
        }
        if path in collections:
            rows = collections[path]
            if method == "GET":
                page = int(query.get("page", [1])[0])
                page_size = int(query.get("page_size", [100])[0])
                items = copy.deepcopy(rows[(page - 1) * page_size:page * page_size])
                if path.endswith("accounts"):
                    for item in items:
                        item["credentials"].pop("api_key", None)
                        item["credentials_status"] = {"has_api_key": True}
                        if not item.get("group_ids"):
                            item.pop("group_ids", None)  # Real API omits an empty binding.
                return 200, {"items": items, "total": len(rows)}
            if method == "POST":
                if path.endswith("keys") and self.transient_key_limits:
                    self.transient_key_limits -= 1
                    return 429, None
                if path.endswith("keys") and (self.key_limit or self.hourly_key_limit):
                    return 429, None
                if path.endswith("keys") and self.key_count_limit:
                    return 403, None
                if path.endswith("groups") and self.deny_groups:
                    return 403, None
                if path.endswith("groups") and any(row["name"] == body["name"] for row in rows):
                    return 409, None
                if path.endswith("accounts") and self.deny_accounts:
                    return 400, {"message": "account rejected"}
                created = copy.deepcopy(body)
                if path.endswith("groups"):
                    self.store_pricing(created, created)
                created["id"] = max([item["id"] for item in rows] + [10]) + 1
                created["status"] = "active"
                if path.endswith("keys"):
                    created.update({"key": f"sk-fake-test-secret-{created['id']}", "quota": 0, "quota_used": 0})
                if path.endswith("accounts"):
                    created["schedulable"] = True
                    if self.ignore_account_groups_on_create:
                        created.pop("group_ids", None)
                rows.append(created)
                return 200, copy.deepcopy(created)
        for root, rows in collections.items():
            if path.startswith(root + "/"):
                item_id = int(path.rsplit("/", 1)[1])
                row = next((item for item in rows if item["id"] == item_id), None)
                if row is None:
                    return 404, None
                if method == "PUT":
                    body.pop("schedulable", None)  # Real API requires the separate POST route.
                    body = copy.deepcopy(body)
                    if root.endswith("groups"):
                        if any(other["id"] != item_id and other["name"] == body.get("name") for other in rows):
                            return 409, None
                        self.store_pricing(body, row)
                    row.update(body)
                    return 200, copy.deepcopy(row)
                return 200, copy.deepcopy(row)
        return 404, None

    @staticmethod
    def store_pricing(body, group):
        """Like Sub2API: price cards gain ids, the group platform and empty optional prices; [] reads back null."""
        if "model_pricing" in body:
            body["model_pricing"] = [{"id": index, "intervals": None, "cache_write_1h_price": None, "fast_multiplier": None,
                                      **entry, "platform": entry.get("platform") or group.get("platform")}
                                     for index, entry in enumerate(body["model_pricing"], 1)] or None

    def mutations(self):
        return [(method, path, body) for method, path, body in self.requests
                if method in {"POST", "PUT", "DELETE"} and "/auth/" not in path]


class SyncIntegrationTests(unittest.TestCase):
    def setUp(self):
        self.fake = FakeSites()
        fake = self.fake

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                self.respond()

            def do_POST(self):
                self.respond()

            def do_PUT(self):
                self.respond()

            def respond(self):
                length = int(self.headers.get("Content-Length", 0))
                payload = json.loads(self.rfile.read(length)) if length else None
                status, data = fake.handle(self.command, self.path, self.headers, payload)
                envelope = {"code": 0 if status == 200 else status,
                            "message": "success" if status == 200 else "rejected", "data": data}
                if reason := fake.error_reason(status, self.path):
                    envelope["reason"] = reason
                raw = json.dumps(envelope).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def log_message(self, *args):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
        self.thread.start()
        self.temp = tempfile.TemporaryDirectory()
        root = f"http://127.0.0.1:{self.server.server_port}"
        self.config = Config(
            upstream_base=root + "/up", target_base=root + "/down",
            upstream_email="test@example.com", upstream_password="test-password",
            target_admin_api_key="test-admin-key", dry_run=False,
            request_interval=0, rate_limit_retries=0, providers_min_groups=0,  # tiny isolated fixtures
            state_file=Path(self.temp.name) / "state.json",
            report_file=Path(self.temp.name) / "report.json")

    def tearDown(self):
        forbidden = [(method, path) for method, path, _ in self.fake.mutations() if method == "DELETE"]
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()
        self.temp.cleanup()
        self.assertEqual(forbidden, [], "Synchronization must never delete or disable routes")

    def cycle(self):
        return Synchronizer(self.config, State(self.config)).cycle()

    def test_create_healthy_group_and_model_then_repeat_without_duplicates_or_writes(self):
        report = self.cycle()
        self.assertEqual(report["usable_groups"], 1)
        # Only model-a is healthy, which qualifies the group; every declared model is routed.
        self.assertEqual(report["groups"][0]["models"], DECLARED)
        self.assertEqual(report["groups"][0]["local_rate"], 0.25)
        self.assertEqual(len(self.fake.keys), 1)
        self.assertEqual(len(self.fake.accounts), 1)
        self.assertEqual(len(self.fake.local_groups), 2)
        group = self.fake.local_groups[-1]
        self.assertIn("[sub2api-sync:", group["description"])
        self.assertEqual(group["model_allowlist"], {"enabled": True, "models": DECLARED})
        self.assertEqual(self.fake.accounts[0]["credentials"]["model_mapping"], {model: model for model in DECLARED})
        self.fake.requests.clear()
        report = self.cycle()
        self.assertEqual(report["errors"], [])
        self.assertEqual(self.fake.mutations(), [])
        self.assertEqual(self.fake.logins, 1)

    def test_unavailable_preserves_routes_even_with_legacy_disable_flag(self):
        self.cycle()
        group_id = self.fake.local_groups[-1]["id"]
        account_id = self.fake.accounts[0]["id"]
        before = copy.deepcopy((self.fake.local_groups, self.fake.accounts, self.fake.keys))
        self.config.disable_unavailable = True
        self.fake.requests.clear()
        self.fake.health = "failed"
        self.cycle()
        self.assertEqual((self.fake.local_groups, self.fake.accounts, self.fake.keys), before)
        self.assertEqual(self.fake.mutations(), [])
        self.fake.health = "healthy"
        self.cycle()
        self.assertEqual(self.fake.local_groups[-1]["id"], group_id)
        self.assertEqual(self.fake.accounts[0]["id"], account_id)
        self.assertEqual(self.fake.local_groups[-1]["status"], "active")
        self.assertTrue(self.fake.accounts[0]["schedulable"])
        self.assertEqual(len(self.fake.keys), 1)

    def test_zero_user_rate_and_rate_factor_are_preserved(self):
        self.fake.rates = {"7": 0}
        self.config.rate_factor = Decimal("1.2")
        self.cycle()
        self.assertEqual(self.fake.local_groups[-1]["rate_multiplier"], 0)
        self.assertEqual(self.fake.accounts[0]["rate_multiplier"], 0)
        self.fake.rates = {"7": 0.25}
        self.cycle()
        self.assertEqual(self.fake.local_groups[-1]["rate_multiplier"], 0.3)
        self.assertEqual(self.fake.accounts[0]["rate_multiplier"], 0.25)

    def test_renamed_upstream_key_is_retained_and_reused_after_recovery(self):
        self.cycle()
        key_id = self.fake.keys[0]["id"]
        self.fake.keys[0]["name"] = "Human renamed this Key"
        self.fake.health = "failed"
        self.cycle()
        self.fake.health = "healthy"
        self.cycle()
        self.assertEqual(len(self.fake.keys), 1)
        self.assertEqual(State(self.config).data["groups"]["7"]["upstream_key_id"], key_id)
        self.assertFalse(any(method == "DELETE" for method, _, _ in self.fake.requests))

    def test_upstream_key_deletion_is_prohibited(self):
        client = Client(self.config, State(self.config), "upstream")
        with self.assertRaises(SyncError):
            client.request("DELETE", "/keys/11")
        self.assertEqual(self.fake.requests, [])

    def test_preview_does_not_create_keys_groups_or_accounts(self):
        self.config.dry_run = True
        report = self.cycle()
        self.assertTrue(report["target_verified"])
        self.assertEqual(self.fake.mutations(), [])
        self.assertEqual(report["actions"][0]["action"], "create")

    def test_fresh_provider_snapshot_is_read_once_without_retry(self):
        with patch("sync_sub2api.time.sleep") as sleep:
            Synchronizer(self.config, State(self.config)).load_snapshot()
        requests = [path for _, path, _ in self.fake.requests if path == "/up/api/v2/public/providers"]
        self.assertEqual(len(requests), 1)
        sleep.assert_not_called()
        self.assertEqual(self.fake.mutations(), [])

    def test_tiny_provider_snapshots_retry_then_preserve_all_installed_resources(self):
        self.config.providers_min_groups = 2
        self.cycle()
        before = copy.deepcopy((self.fake.local_groups, self.fake.accounts, self.fake.keys))
        fresh = self.fake.providers()
        for count in (0, 1):
            for total in (count, fresh["total"]):
                with self.subTest(count=count, total=total):
                    tiny = {**fresh, "items": fresh["items"][:count], "total": total}
                    self.fake.requests.clear()
                    with patch.object(self.fake, "providers", return_value=tiny) as fetch:
                        with patch("sync_sub2api.time.sleep") as sleep, self.assertLogs("sub2api-sync", "INFO") as logs:
                            with self.assertRaisesRegex(SyncError, "低于全局最少数量 2"):
                                self.cycle()
                    self.assertEqual(fetch.call_count, 4)
                    self.assertEqual(sleep.call_args_list, [call(5), call(10), call(20)])
                    counts = [record.getMessage() for record in logs.records
                              if record.getMessage().startswith("供应商大厅监测渠道数量：")]
                    self.assertEqual(len(counts), 4)
                    self.assertTrue(all(f"数量：{count}（" in message for message in counts))
                    self.assertEqual(self.fake.mutations(), [])
                    self.assertFalse(any(path.startswith("/down/") for _, path, _ in self.fake.requests))
                    self.assertEqual((self.fake.local_groups, self.fake.accounts, self.fake.keys), before)

    def test_provider_count_retry_recovers_and_logs_every_response(self):
        self.config.providers_min_groups = 2
        fresh = self.fake.providers()
        empty = {**fresh, "items": [], "total": 0}
        tiny = {**fresh, "items": fresh["items"][:1], "total": 1}
        with patch.object(self.fake, "providers", side_effect=[empty, tiny, fresh]) as fetch:
            with patch("sync_sub2api.time.sleep") as sleep, self.assertLogs("sub2api-sync", "INFO") as logs:
                report = self.cycle()
        self.assertEqual(fetch.call_count, 3)
        self.assertEqual(sleep.call_args_list, [call(5), call(10)])
        counts = [record.args[0] for record in logs.records if record.msg.startswith("供应商大厅监测渠道数量：")]
        self.assertEqual(counts, [0, 1, 3])
        self.assertEqual((report["usable_groups"], report["errors"]), (1, []))
        self.assertEqual(len(self.fake.accounts), 1)

    def test_provider_count_is_global_and_accepts_the_exact_threshold(self):
        self.config.providers_min_groups = 3
        self.config.sync_limits = {"openai": 1}
        self.fake.groups[1]["platform"] = "deepseek"
        self.fake.groups[2]["platform"] = "gemini"
        with patch("sync_sub2api.time.sleep") as sleep:
            report = self.cycle()
        sleep.assert_not_called()
        self.assertEqual(report["usable_groups"], 1)
        self.assertEqual(report["sync_limits"], {"openai": 1})

    def test_provider_count_guard_also_applies_to_supplied_snapshots(self):
        self.config.providers_min_groups = 2
        fresh = self.fake.providers()
        tiny = {**fresh, "items": fresh["items"][:1], "total": 1}
        with self.assertRaisesRegex(SyncError, "监测渠道数量异常"):
            Synchronizer(self.config, State(self.config)).cycle(snapshot=(self.fake.groups, self.fake.rates, tiny))
        self.assertEqual(self.fake.mutations(), [])

    def test_provider_count_guard_can_be_disabled_for_small_sites(self):
        self.config.providers_min_groups = 0
        empty = {**self.fake.providers(), "items": [], "total": 0}
        with patch.object(self.fake, "providers", return_value=empty) as fetch:
            with patch("sync_sub2api.time.sleep") as sleep:
                snapshot = Synchronizer(self.config, State(self.config)).load_snapshot()
        self.assertEqual(fetch.call_count, 1)
        sleep.assert_not_called()
        self.assertEqual(snapshot[2]["items"], [])

    def test_probe_refresh_retries_even_when_outer_snapshot_is_fresh(self):
        fresh = self.fake.providers()
        for field, value in (("availability_unknown", True), ("probe_expires_at", iso_after(-30))):
            with self.subTest(field=field):
                pending = copy.deepcopy(fresh)
                for item in pending["items"]:
                    item[field] = value
                with patch.object(self.fake, "providers", side_effect=[pending, fresh]) as fetch:
                    with patch("sync_sub2api.time.sleep") as sleep, self.assertLogs("sub2api-sync", "INFO") as logs:
                        engine = Synchronizer(self.config, State(self.config))
                        groups, rates, providers = engine.load_snapshot()
                self.assertEqual(fetch.call_count, 2)
                sleep.assert_called_once_with(5)
                selected, _ = select_usable(groups, rates, providers, self.config, engine.upstream.server_time)
                self.assertEqual([row.source["id"] for row in selected], [7])
                self.assertTrue(all(record.levelno == logging.INFO for record in logs.records))
                self.assertEqual(self.fake.mutations(), [])

    def test_probe_refresh_retries_are_bounded_and_preserve_routes(self):
        self.cycle()
        before = copy.deepcopy((self.fake.local_groups, self.fake.accounts, self.fake.keys))
        self.fake.requests.clear()
        for group in self.fake.groups:
            self.fake.provider_overrides[group["id"]] = {"availability_unknown": True,
                                                         "probe_expires_at": iso_after(-30)}
        with patch("sync_sub2api.time.sleep") as sleep:
            report = self.cycle()
        requests = [path for _, path, _ in self.fake.requests if path == "/up/api/v2/public/providers"]
        self.assertEqual(len(requests), 4)
        self.assertEqual(sleep.call_args_list, [call(5), call(10), call(20)])
        self.assertEqual(report["excluded_reasons"], {"availability_unknown": 3})
        self.assertEqual(report["usable_groups"], 0)
        self.assertEqual(self.fake.mutations(), [])
        self.assertEqual((self.fake.local_groups, self.fake.accounts, self.fake.keys), before)

    def test_probe_refresh_retry_still_rejects_incomplete_snapshots(self):
        fresh = self.fake.providers()
        pending = copy.deepcopy(fresh)
        for item in pending["items"]:
            item["availability_unknown"] = True
        with patch.object(self.fake, "providers", side_effect=[
                pending, {**fresh, "total": fresh["total"] + 1}]) as fetch:
            with patch("sync_sub2api.time.sleep") as sleep:
                with self.assertRaisesRegex(SyncError, "快照不完整"):
                    self.cycle()
        self.assertEqual(fetch.call_count, 2)
        sleep.assert_called_once_with(5)
        self.assertEqual(self.fake.mutations(), [])

    def test_one_expired_channel_does_not_delay_healthy_alternatives(self):
        self.fake.provider_overrides[8] = {"availability_unknown": True}
        with patch("sync_sub2api.time.sleep") as sleep:
            self.cycle()
        sleep.assert_not_called()
        self.assertEqual(len(self.fake.accounts), 1)

    def test_unselected_platform_probe_expiry_does_not_trigger_retry(self):
        self.fake.groups[1]["platform"] = "deepseek"
        self.fake.provider_overrides[8] = {"availability_unknown": True}
        with patch("sync_sub2api.time.sleep") as sleep:
            Synchronizer(self.config, State(self.config)).load_snapshot()
        sleep.assert_not_called()

    def test_stale_provider_snapshot_retries_once_and_recovers(self):
        fresh = self.fake.providers()
        with patch.object(self.fake, "providers", side_effect=[{**fresh, "stale": True}, fresh]) as fetch:
            with patch("sync_sub2api.time.sleep") as sleep:
                report = self.cycle()
        self.assertEqual(fetch.call_count, 2)
        sleep.assert_called_once_with(5)
        self.assertEqual(report["errors"], [])
        self.assertEqual(report["usable_groups"], 1)
        self.assertEqual(len(self.fake.keys), 1)
        self.assertEqual(len(self.fake.accounts), 1)
        self.assertEqual(len(self.fake.local_groups), 2)

    def test_retried_provider_snapshot_still_requires_complete_data(self):
        fresh = self.fake.providers()
        with patch.object(self.fake, "providers", side_effect=[
                {**fresh, "stale": True}, {**fresh, "total": fresh["total"] + 1}]) as fetch:
            with patch("sync_sub2api.time.sleep") as sleep:
                with self.assertRaisesRegex(SyncError, "快照不完整"):
                    self.cycle()
        self.assertEqual(fetch.call_count, 2)
        sleep.assert_called_once_with(5)
        self.assertEqual(self.fake.mutations(), [])

    def test_stale_or_partial_provider_snapshot_never_disables_existing_resources(self):
        self.cycle()
        for field in ("stale", "incomplete"):
            self.fake.requests.clear()
            setattr(self.fake, field, True)
            with patch("sync_sub2api.time.sleep") as sleep:
                with self.assertRaises(SyncError):
                    self.cycle()
            requests = [path for _, path, _ in self.fake.requests if path == "/up/api/v2/public/providers"]
            self.assertEqual(len(requests), 4 if field == "stale" else 1)
            if field == "stale":
                self.assertEqual(sleep.call_args_list, [call(5), call(10), call(20)])
            else:
                sleep.assert_not_called()
            self.assertEqual(self.fake.mutations(), [])
            self.assertEqual(self.fake.local_groups[-1]["status"], "active")
            setattr(self.fake, field, False)

    def test_failed_rate_read_never_writes_or_treats_missing_rate_as_default(self):
        self.cycle()
        self.fake.requests.clear()
        self.fake.fail_rates = True
        with self.assertRaises(APIError):
            self.cycle()
        self.assertEqual(self.fake.mutations(), [])

    def test_expired_health_excludes_models_and_preserves_group(self):
        self.cycle()
        self.fake.requests.clear()
        self.fake.expired = True
        report = self.cycle()
        self.assertEqual(report["usable_groups"], 0)
        self.assertEqual(self.fake.local_groups[-1]["status"], "active")
        self.assertEqual(self.fake.mutations(), [])

    def test_health_flaps_keep_models_and_declared_changes_update_them_without_new_key(self):
        self.cycle()
        group, account = self.synced_group(), self.fake.accounts[0]
        # A model failing its probe stays routable while another declared model keeps the group healthy.
        self.fake.model_health.update({"model-a": "failed", "model-b": "healthy"})
        self.fake.requests.clear()
        self.cycle()
        self.assertEqual(self.fake.mutations(), [])
        self.assertEqual(group["model_allowlist"]["models"], DECLARED)
        # The upstream group's own model list decides the allowlist and the account mapping: a new
        # model is added at once, one it stops declaring stays for MODEL_RETENTION_SECONDS first.
        del self.fake.model_health["model-c"]
        self.fake.model_health["model-d"] = "failed"
        self.cycle()
        retained = ["model-a", "model-b", "model-c", "model-d"]
        self.assertEqual(group["model_allowlist"]["models"], retained)
        self.assertEqual(account["credentials"]["model_mapping"], {model: model for model in retained})
        self.expire_missing_models()
        self.cycle()
        models = ["model-a", "model-b", "model-d"]
        self.assertEqual(group["model_allowlist"]["models"], models)
        self.assertEqual(account["credentials"]["model_mapping"], {model: model for model in models})
        self.assertNotIn("model_missing_since", State(self.config).data["groups"]["7"])
        self.assertEqual(len(self.fake.keys), 1)

    def expire_missing_models(self, state_key=None):
        """Move every recorded `missing since` time past the retention window."""
        state = State(self.config)
        mappings = [state.data[state_key]] if state_key else list(state.data["groups"].values())
        expired = (datetime.now(timezone.utc) - timedelta(seconds=MODEL_RETENTION_SECONDS + 60)).isoformat()
        for mapping in mappings:
            missing = mapping.get("model_missing_since") or {}
            for model in missing:
                missing[model] = expired
        state.save()

    def test_models_the_hall_briefly_leaves_out_stay_routable(self):
        self.cycle()
        group, account = self.synced_group(), self.fake.accounts[0]
        routes = self.routes(group, account)
        self.fake.provider_overrides[7] = {"group_models": [{"model": "model-a"}]}  # model-b/c briefly left out
        self.fake.requests.clear()
        with self.assertLogs("sub2api-sync", "INFO") as logs:
            self.cycle()
        self.assertIn("「Alpha」#7：大厅暂未声明 model-b、model-c，继续保留", "\n".join(logs.output))
        self.assertEqual(self.routes(group, account), routes)
        self.assertEqual([path for _, path, _ in self.fake.mutations()], [])
        self.assertEqual(set(State(self.config).data["groups"]["7"]["model_missing_since"]), {"model-b", "model-c"})
        # The hall lists model-b again: it is no longer tracked, model-c keeps its original start time.
        started = State(self.config).data["groups"]["7"]["model_missing_since"]["model-c"]
        self.fake.provider_overrides[7] = {"group_models": [{"model": "model-a"}, {"model": "model-b"}]}
        with self.assertLogs("sub2api-sync", "INFO") as logs:
            self.cycle()
        self.assertNotIn("暂未声明", "\n".join(logs.output))  # only the first absence is logged
        self.assertEqual(State(self.config).data["groups"]["7"]["model_missing_since"], {"model-c": started})
        self.assertEqual(self.routes(group, account), routes)
        # Still missing after the window: removed from both the allowlist and the account mapping.
        self.expire_missing_models()
        with self.assertLogs("sub2api-sync", "INFO") as logs:
            self.cycle()
        self.assertIn("model-c 已连续 6 小时未在大厅声明，移出白名单", "\n".join(logs.output))
        self.assertEqual(group["model_allowlist"]["models"], ["model-a", "model-b"])
        self.assertEqual(account["credentials"]["model_mapping"], {"model-a": "model-a", "model-b": "model-b"})

    def test_reenabled_route_takes_the_declared_models_without_retention(self):
        self.cycle()
        group = self.synced_group()
        group["status"] = "inactive"  # e.g. retired as surplus earlier
        self.fake.provider_overrides[7] = {"group_models": [{"model": "model-a"}]}
        self.cycle()
        self.assertEqual((group["status"], group["model_allowlist"]["models"]), ("active", ["model-a"]))
        self.assertNotIn("model_missing_since", State(self.config).data["groups"]["7"])

    def test_state_loss_recovers_mapping_from_markers_and_reuses_key(self):
        self.cycle()
        self.config.state_file.unlink()
        report = self.cycle()
        self.assertEqual(report["errors"], [])
        self.assertEqual(len(self.fake.local_groups), 2)
        self.assertEqual(len(self.fake.accounts), 1)
        self.assertEqual(len(self.fake.keys), 1)

    def test_tampered_marker_stops_before_writes(self):
        self.cycle()
        self.fake.local_groups[-1]["description"] = "manually reassigned"
        self.fake.requests.clear()
        with self.assertRaises(SyncError):
            self.cycle()
        self.assertEqual(self.fake.mutations(), [])

    def test_removed_upstream_access_preserves_existing_groups(self):
        self.cycle()
        before = copy.deepcopy((self.fake.local_groups, self.fake.accounts, self.fake.keys))
        self.fake.requests.clear()
        self.fake.groups = [group for group in self.fake.groups if group["id"] != 7]
        self.cycle()
        self.assertEqual((self.fake.local_groups, self.fake.accounts, self.fake.keys), before)
        self.assertEqual(self.fake.mutations(), [])

    def test_failed_account_creation_preserves_group_and_repairs_on_retry(self):
        self.fake.deny_accounts = True
        report = Synchronizer(self.config, State(self.config)).cycle()
        self.assertTrue(report["errors"])
        created = self.fake.local_groups[-1]
        self.assertIn("[7]", created["name"])
        self.assertEqual(created["status"], "active")
        self.assertIn("no_bound_account", [row.get("reason") for row in report["actions"]])
        self.assertEqual(self.fake.accounts, [])
        self.fake.deny_accounts = False
        report = Synchronizer(self.config, State(self.config)).cycle()
        self.assertEqual(report["errors"], [])
        self.assertEqual(self.fake.local_groups[-1]["status"], "active")
        self.assertEqual(self.fake.accounts[0]["group_ids"], [created["id"]])

    def test_account_created_without_group_is_assigned_and_repaired(self):
        self.fake.ignore_account_groups_on_create = True
        report = Synchronizer(self.config, State(self.config)).cycle()
        self.assertEqual(report["errors"], [])
        group = self.fake.local_groups[-1]
        self.assertEqual(self.fake.accounts[0]["group_ids"], [group["id"]])
        self.assertEqual(group["status"], "active")
        # An account whose group selection was later cleared is assigned again.
        self.fake.accounts[0].pop("group_ids")
        report = Synchronizer(self.config, State(self.config)).cycle()
        self.assertEqual(report["errors"], [])
        self.assertEqual(self.fake.accounts[0]["group_ids"], [group["id"]])

    def test_group_without_account_keeps_status_while_key_is_pending(self):
        Synchronizer(self.config, State(self.config)).cycle()
        group = self.fake.local_groups[-1]
        self.fake.accounts.clear()      # account deleted on the server
        self.fake.keys.clear()          # and its upstream Key is gone
        self.config.auto_create_keys = False
        report = Synchronizer(self.config, State(self.config)).cycle()
        self.assertEqual(report["pending"], 1)
        self.assertEqual(group["status"], "active")
        self.assertTrue(report["errors"])
        self.config.auto_create_keys = True
        Synchronizer(self.config, State(self.config)).cycle()
        self.assertEqual(group["status"], "active")
        self.assertEqual(self.fake.accounts[0]["group_ids"], [group["id"]])

    def test_final_audit_reports_unschedulable_account_without_disabling_group(self):
        Synchronizer(self.config, State(self.config)).cycle()
        group = self.fake.local_groups[-1]
        self.fake.accounts[0]["schedulable"] = False
        self.fake.ignore_schedulable = True
        report = Synchronizer(self.config, State(self.config)).cycle()
        self.assertEqual(group["status"], "active")
        self.assertIn("no_bound_account", [row.get("reason") for row in report["actions"]])
        self.assertEqual(State(self.config).data["groups"]["7"]["last_reason"], "no_bound_account")
        self.fake.ignore_schedulable = False
        report = Synchronizer(self.config, State(self.config)).cycle()
        self.assertEqual(report["errors"], [])
        self.assertEqual(group["status"], "active")

    def test_active_account_bound_to_multiple_groups_needs_no_writes(self):
        self.cycle()
        self.fake.accounts[0]["group_ids"].append(1)
        before = copy.deepcopy((self.fake.local_groups, self.fake.accounts, self.fake.keys))
        self.fake.requests.clear()
        report = self.cycle()
        self.assertEqual(report["errors"], [])
        self.assertEqual((self.fake.local_groups, self.fake.accounts, self.fake.keys), before)
        self.assertEqual(self.fake.mutations(), [])

    def test_excluded_group_metadata_is_saved_as_one_batch(self):
        self.fake.healthy_group_ids = {7, 8, 9}
        self.cycle()
        self.config.sync_limits = {}
        self.fake.requests.clear()
        state = State(self.config)
        with patch.object(state, "save", wraps=state.save) as save:
            report = Synchronizer(self.config, state).cycle()
        self.assertEqual(report["errors"], [])
        self.assertEqual(save.call_count, 1)
        self.assertEqual(self.fake.mutations(), [])
        stored = State(self.config).data["groups"]
        self.assertEqual(len(stored), 3)
        self.assertTrue(all(row["last_status"] == "active" and row["last_reason"] == "platform_not_selected"
                            for row in stored.values()))

    def test_binding_repair_keeps_snapshot_and_newly_added_bindings(self):
        self.cycle()
        account = self.fake.accounts[0]
        group_id = self.fake.local_groups[-1]["id"]
        account["group_ids"] = [1]
        stale = copy.deepcopy(account)
        account["group_ids"].append(99)  # Another group was bound after the list response.
        self.fake.requests.clear()
        client = Client(self.config, State(self.config), "target")
        ensure_account_binding(client, stale, group_id, "test")
        self.assertEqual(account["group_ids"], sorted([1, 99, group_id]))
        self.assertEqual(stale["group_ids"], account["group_ids"])
        self.assertEqual(self.fake.mutations(), [
            ("PUT", f"/down/api/v1/admin/accounts/{account['id']}", {"group_ids": account["group_ids"]})])

    def test_binding_repair_skips_write_when_fresh_read_already_has_target(self):
        self.cycle()
        account = self.fake.accounts[0]
        group_id = self.fake.local_groups[-1]["id"]
        account["group_ids"].append(1)
        stale = {**account, "group_ids": [1]}
        self.fake.requests.clear()
        ensure_account_binding(Client(self.config, State(self.config), "target"), stale, group_id, "test")
        self.assertEqual(set(stale["group_ids"]), {1, group_id})
        self.assertEqual(self.fake.mutations(), [])

    def test_pending_or_failed_key_read_preserves_existing_route(self):
        self.cycle()
        before = copy.deepcopy((self.fake.local_groups, self.fake.accounts, self.fake.keys))
        self.fake.rates["7"] = .5
        self.fake.model_health["model-d"] = "failed"  # newly declared by the upstream group
        # A failed read is retried in full next round; nothing is written meanwhile.
        self.fake.requests.clear()
        engine = Synchronizer(self.config, State(self.config))
        with patch.object(engine, "_get_key", side_effect=SyncError("Key read failed")):
            report = engine.cycle()
        self.assertTrue(report["errors"])
        self.assertEqual((self.fake.local_groups, self.fake.accounts, self.fake.keys), before)
        self.assertEqual(self.fake.mutations(), [])
        self.assertEqual(State(self.config).data["groups"]["7"]["last_status"], "active")
        # A pending Key can last for days: the route keeps its Key, status and bindings; it gains models the
        # upstream newly declares (account first, with the Key it already uses) and bills at the upstream rate.
        self.fake.requests.clear()
        engine = Synchronizer(self.config, State(self.config))
        with patch.object(engine, "_get_key", return_value=None):
            report = engine.cycle()
        self.assertEqual((report["pending"], report["billing_refreshed"], report["models_added"]), (1, 1, 1))
        self.assertIn({"upstream_id": 7, "action": "add_models", "models": ["model-d"]}, report["actions"])
        group, account = self.synced_group(), self.fake.accounts[0]
        models = DECLARED + ["model-d"]
        credentials = {**before[1][0]["credentials"], "model_mapping": {model: model for model in models}}
        self.assertEqual(self.fake.mutations(), [
            ("PUT", f"/down/api/v1/admin/accounts/{account['id']}", {"credentials": credentials}),
            ("PUT", f"/down/api/v1/admin/groups/{group['id']}", {"model_allowlist": {"enabled": True, "models": models}}),
            ("PUT", f"/down/api/v1/admin/groups/{group['id']}", {"rate_multiplier": .5}),
            ("PUT", f"/down/api/v1/admin/accounts/{account['id']}", {"rate_multiplier": .5})])
        self.assertEqual(account["credentials"]["api_key"], before[1][0]["credentials"]["api_key"])
        self.assertEqual((group["status"], account["group_ids"]), (before[0][-1]["status"], before[1][0]["group_ids"]))
        self.assertEqual(self.fake.keys, before[2])
        self.assertEqual(State(self.config).data["groups"]["7"]["models"], models)
        stored = State(self.config).data["groups"]["7"]
        self.assertEqual((stored["last_status"], stored["last_rate"], stored["source_rate"]), ("active", .5, .5))
        self.assertEqual(self.cycle()["errors"], [])
        self.assertEqual(group["model_allowlist"]["models"], DECLARED + ["model-d"])
        self.assertEqual(len(self.fake.keys), 1)

    def test_failed_account_update_leaves_group_unmodified_and_retry_reuses_resources(self):
        self.cycle()
        before = copy.deepcopy((self.fake.local_groups, self.fake.accounts, self.fake.keys))
        self.fake.rates["7"] = .5
        self.fake.model_health["model-d"] = "failed"  # newly declared by the upstream group
        engine = Synchronizer(self.config, State(self.config))
        original = engine.target.request

        def reject_account_update(method, path, *args, **kwargs):
            if method == "PUT" and path.startswith("/admin/accounts/"):
                raise SyncError("Account update failed")
            return original(method, path, *args, **kwargs)

        self.fake.requests.clear()
        with patch.object(engine.target, "request", side_effect=reject_account_update):
            report = engine.cycle()
        self.assertTrue(report["errors"])
        self.assertEqual((self.fake.local_groups, self.fake.accounts, self.fake.keys), before)
        self.assertEqual(self.fake.mutations(), [])
        self.assertEqual(self.cycle()["errors"], [])
        self.assertEqual(self.fake.local_groups[-1]["id"], before[0][-1]["id"])
        self.assertEqual(self.fake.accounts[0]["id"], before[1][0]["id"])
        self.assertEqual(len(self.fake.keys), 1)
        self.assertEqual(self.fake.local_groups[-1]["model_allowlist"]["models"], DECLARED + ["model-d"])
        mutations = self.fake.mutations()
        account_write = next(i for i, (_, path, _) in enumerate(mutations) if "/accounts/" in path)
        group_write = next(i for i, (_, path, _) in enumerate(mutations) if "/groups/" in path)
        self.assertLess(account_write, group_write)

    def test_failed_group_update_keeps_routes_active_and_retries_in_place(self):
        self.cycle()
        before = copy.deepcopy(self.fake.local_groups)
        account_id, key_id = self.fake.accounts[0]["id"], self.fake.keys[0]["id"]
        self.fake.rates["7"] = .5
        engine = Synchronizer(self.config, State(self.config))
        original = engine.target.request

        def reject_group_update(method, path, *args, **kwargs):
            if method == "PUT" and path.startswith("/admin/groups/"):
                raise SyncError("Group update failed")
            return original(method, path, *args, **kwargs)

        with patch.object(engine.target, "request", side_effect=reject_group_update):
            report = engine.cycle()
        self.assertTrue(report["errors"])
        self.assertEqual(self.fake.local_groups, before)
        self.assertEqual(self.fake.accounts[0]["status"], "active")
        self.assertTrue(self.fake.accounts[0]["schedulable"])
        self.assertEqual(self.cycle()["errors"], [])
        self.assertEqual(self.fake.local_groups[-1]["id"], before[-1]["id"])
        self.assertEqual(self.fake.local_groups[-1]["rate_multiplier"], .5)
        self.assertEqual(self.fake.accounts[0]["id"], account_id)
        self.assertEqual(self.fake.keys[0]["id"], key_id)

    def synced_account(self, upstream_id=7):
        local_id = State(self.config).data["groups"][str(upstream_id)]["local_account_id"]
        return next(row for row in self.fake.accounts if row["id"] == local_id)

    def routes(self, group, account):
        """Everything that decides whether and where a request is routed."""
        return copy.deepcopy((group["model_allowlist"], group["status"], account["credentials"],
                              account["group_ids"], account["status"], account["schedulable"]))

    def test_unhealthy_group_keeps_its_route_but_bills_at_current_upstream_prices(self):
        self.config.price_sync_platforms = {"openai"}
        self.fake.model_prices = {"model-a": {"input_per_million": 1, "output_per_million": 4}}
        self.cycle()
        group, account = self.synced_group(), self.fake.accounts[0]
        routes = self.routes(group, account)
        self.fake.health = "failed"  # no healthy model left: the route is kept as it is
        self.fake.rates["7"] = .5
        self.fake.model_prices["model-a"]["input_per_million"] = 2
        self.fake.requests.clear()
        with self.assertLogs("sub2api-sync", "INFO") as logs:
            report = self.cycle()
        self.assertEqual(report["usable_groups"], 0)
        self.assertEqual((report["billing_refreshed"], report["pricing_updated"]), (1, 1))
        self.assertIn({"upstream_id": 7, "action": "refresh_billing", "group_fields": ["model_pricing", "rate_multiplier"],
                       "account_fields": ["rate_multiplier"]}, report["actions"])
        self.assertIn("「Alpha」#7：保留现有路由，计费已按上游更新（倍率 0.25 → 0.5、模型价格、账号成本倍率 → 0.5）",
                      "\n".join(logs.output))
        self.assertEqual([(path, sorted(body)) for _, path, body in self.fake.mutations()], [
            (f"/down/api/v1/admin/groups/{group['id']}", ["model_pricing", "rate_multiplier"]),
            (f"/down/api/v1/admin/accounts/{account['id']}", ["rate_multiplier"])])
        self.assertEqual((group["rate_multiplier"], account["rate_multiplier"]), (.5, .5))
        self.assertEqual(group["model_pricing"][0]["input_price"], 2e-6)
        self.assertEqual(self.routes(group, account), routes)
        stored = State(self.config).data["groups"]["7"]
        self.assertEqual((stored["last_rate"], stored["source_rate"], stored["last_reason"]), (.5, .5, "no_healthy_models"))
        self.fake.requests.clear()
        self.assertEqual(self.cycle()["billing_refreshed"], 0)
        self.assertEqual(self.fake.mutations(), [])

    def test_kept_route_gains_newly_declared_models_with_its_own_key(self):
        self.cycle()
        group, account = self.synced_group(), self.fake.accounts[0]
        keys = copy.deepcopy(self.fake.keys)
        self.fake.health = "failed"  # no healthy model left: the route is kept as it is
        self.fake.model_health["model-d"] = "failed"  # newly declared by the upstream group
        self.config.dry_run = True
        self.fake.requests.clear()
        preview = self.cycle()
        self.assertIn({"upstream_id": 7, "action": "add_models", "models": ["model-d"]}, preview["actions"])
        self.assertEqual(self.fake.mutations(), [])
        self.config.dry_run = False
        with self.assertLogs("sub2api-sync", "INFO") as logs:
            report = self.cycle()
        self.assertEqual((report["usable_groups"], report["models_added"]), (0, 1))
        self.assertIn("「Alpha」#7：保留现有路由，上游新增模型 model-d，已加入白名单", "\n".join(logs.output))
        models = DECLARED + ["model-d"]
        self.assertEqual(group["model_allowlist"], {"enabled": True, "models": models})
        self.assertEqual(account["credentials"]["model_mapping"], {model: model for model in models})
        self.assertEqual(account["credentials"]["api_key"], keys[0]["key"])
        self.assertEqual((group["status"], account["status"], account["schedulable"]), ("active", "active", True))
        self.assertEqual(self.fake.keys, keys)
        # Kept routes only gain models: one the upstream stops declaring stays, and nothing is written.
        del self.fake.model_health["model-c"]
        self.fake.requests.clear()
        self.cycle()
        self.assertEqual(self.fake.mutations(), [])
        self.assertEqual(group["model_allowlist"]["models"], models)

    def test_kept_route_migrates_only_with_a_confirmed_key_and_adds_models_in_the_same_write(self):
        self.cycle()
        original = self.config.upstream_base
        self.config = replace(self.config, upstream_base=original + "-v2", upstream_identity_base=original)
        account = self.fake.accounts[0]
        original_credentials = copy.deepcopy(account["credentials"])
        state = State(self.config)
        digest = state.data["groups"]["7"]["key_digest"]
        state.data["groups"]["7"]["key_digest"] = "mismatched-digest"
        state.save()
        self.fake.healthy_group_ids.clear()
        self.fake.model_health["model-d"] = "failed"
        self.fake.requests.clear()

        unconfirmed = self.cycle()

        self.assertEqual(unconfirmed["errors"], [])
        self.assertEqual(unconfirmed["endpoints_updated"], 0)
        self.assertIn("无法确认当前上游 Key", next(warning["warning"] for warning in unconfirmed["warnings"]
                                                 if warning.get("account_id") == account["id"]))
        self.assertEqual(account["credentials"], original_credentials)
        self.assertEqual(self.fake.mutations(), [])

        state = State(self.config)
        state.data["groups"]["7"]["key_digest"] = digest
        state.save()
        self.fake.requests.clear()
        recovered = self.cycle()

        self.assertEqual((recovered["errors"], recovered["endpoints_updated"], recovered["models_added"]), ([], 1, 1))
        self.assertEqual(account["credentials"], {**original_credentials, "base_url": self.config.upstream_base,
                         "model_mapping": {**original_credentials["model_mapping"], "model-d": "model-d"}})
        self.assertEqual(len([1 for method, path, body in self.fake.mutations() if method == "PUT" and
                              path == f"/down/api/v1/admin/accounts/{account['id']}" and "credentials" in body]), 1)
        self.assertFalse(any(path.startswith("/up-v2/") for _, path, _ in self.fake.mutations()))

    def test_kept_route_endpoint_update_is_deferred_when_the_cycle_halts(self):
        self.cycle()
        old_accounts = copy.deepcopy(self.fake.accounts)
        original = self.config.upstream_base
        self.config = replace(self.config, upstream_base=original + "-v2", upstream_identity_base=original)
        self.fake.healthy_group_ids = {8}
        self.fake.deny_groups = True
        self.fake.requests.clear()

        report = self.cycle()

        self.assertIn("HTTP 403", report["errors"][0]["error"])
        self.assertEqual((report["endpoints_updated"], report["warnings"]), (0, []))
        self.assertEqual(self.fake.accounts, old_accounts)
        self.assertFalse(any("/admin/accounts/" in path for _, path, _ in self.fake.mutations()))

    def test_endpoint_enforcement_continues_on_an_account_error_and_stops_on_rate_limit(self):
        self.fake.healthy_group_ids = {7, 8, 9}
        self.cycle()
        original_accounts = copy.deepcopy(self.fake.accounts)
        original = self.config.upstream_base
        self.config = replace(self.config, upstream_base=original + "-v2", upstream_identity_base=original)
        self.fake.healthy_group_ids.clear()
        engine = Synchronizer(self.config, State(self.config))
        request = engine.target.request
        attempts = []

        def refuse_update(method, path, payload=None):
            if method == "PUT" and path.startswith("/admin/accounts/") and "credentials" in payload:
                attempts.append(int(path.rsplit("/", 1)[1]))
                raise APIError(400 if len(attempts) == 1 else 429, method, path)
            return request(method, path, payload)

        with patch.object(engine.target, "request", side_effect=refuse_update):
            report = engine.cycle()

        self.assertEqual(len(original_accounts), 3)
        self.assertEqual(attempts, [account["id"] for account in original_accounts[:2]])
        self.assertEqual([entry["account_id"] for entry in report["errors"]], attempts)
        self.assertEqual(report["endpoints_updated"], 0)
        self.assertEqual(self.fake.accounts, original_accounts)

    def test_endpoint_key_fallback_requires_recorded_id_or_one_usable_named_key(self):
        self.cycle()
        original = self.config.upstream_base
        config = replace(self.config, upstream_base=original + "-v2", upstream_identity_base=original)
        engine = Synchronizer(config, State(config))
        first = self.fake.keys[0]
        second = {**first, "id": first["id"] + 1, "key": "sk-second-test-key"}
        self.fake.keys.append(second)
        account = engine.target.list_all("/admin/accounts")[0]
        self.fake.requests.clear()

        with self.assertLogs("sub2api-sync", "WARNING") as logs:
            result = engine.refresh_account_base_url(account, 7, None, None, "保留路由", allow_key_name_fallback=True)
        self.assertIsNone(result)
        self.assertIn("无法确认当前上游 Key", "\n".join(logs.output))
        self.assertEqual(self.fake.mutations(), [])

        for recorded_id in (second["id"] + 1, second["id"]):
            with self.subTest(recorded_id=recorded_id):
                # The first key still has the canonical name and is usable.
                engine.keys = None
                second["status"] = "inactive"
                self.assertIsNone(engine.refresh_account_base_url(
                    account, 7, recorded_id, None, "保留路由", allow_key_name_fallback=True))
                self.assertEqual(self.fake.mutations(), [])

        second.update(status="active", name="renamed")
        engine.keys = [{**second, "key": "sk-***"}]
        with patch.object(engine.upstream, "request", return_value=first) as detail:
            mismatched = engine.refresh_account_base_url(
                account, 7, second["id"], None, "保留路由", allow_key_name_fallback=True)
        detail.assert_called_once_with("GET", f"/keys/{second['id']}")
        self.assertIsNone(mismatched)
        self.assertEqual(self.fake.mutations(), [])

        engine.keys = None
        resolved = engine.refresh_account_base_url(
            account, 7, second["id"], None, "保留路由", allow_key_name_fallback=True)

        self.assertEqual(resolved["id"], second["id"])
        self.assertEqual(self.fake.accounts[0]["credentials"]["api_key"], second["key"])
        self.assertEqual(self.fake.accounts[0]["credentials"]["base_url"], config.upstream_base)
        self.assertEqual(len(self.fake.mutations()), 1)

    def test_endpoint_enforcement_skips_ambiguous_or_mismatched_local_resources(self):
        self.cycle()
        original = self.config.upstream_base
        config = replace(self.config, upstream_base=original + "-v2", upstream_identity_base=original)
        engine = Synchronizer(config, State(config))
        mapping = engine.state.data["groups"]["7"]
        group = next(row for row in engine.target.list_all("/admin/groups") if row["id"] == mapping["local_group_id"])
        account = engine.target.list_all("/admin/accounts")[0]
        duplicate_group = {**group, "id": group["id"] + 100}
        duplicate_account = {**account, "id": account["id"] + 100, "status": "inactive", "schedulable": False}
        cases = (
            ("duplicate group", [group, duplicate_group], [account], {}),
            ("duplicate inactive account", [group], [account, duplicate_account], {}),
            ("recorded account differs", [group], [account], {"local_account_id": duplicate_account["id"]}),
            ("recorded group differs", [group], [account], {"local_group_id": duplicate_group["id"]}),
            ("group not bound", [group], [{**account, "group_ids": [duplicate_group["id"]]}], {}),
            ("group resolved by state is not bound", [{**group, "description": ""}],
             [{**account, "group_ids": [duplicate_group["id"]]}], {}),
        )
        self.fake.requests.clear()
        with patch.object(engine, "refresh_account_base_url", wraps=engine.refresh_account_base_url) as refresh:
            for case, groups, accounts, overrides in cases:
                with self.subTest(case=case), self.assertLogs("sub2api-sync", "WARNING"):
                    engine.state.data["groups"]["7"] = {**mapping, **overrides}
                    report = {"actions": [], "warnings": [], "errors": []}
                    engine._enforce_upstream_base(groups, accounts, report)
                    self.assertEqual(report["errors"], [])
                    self.assertEqual(report["actions"], [])
                    self.assertEqual([entry["account_id"] for entry in report["warnings"]], [account["id"]])
            refresh.assert_not_called()
        self.assertEqual(self.fake.mutations(), [])
        self.assertEqual(engine.endpoints_updated, 0)

    def test_unbound_preserved_route_cannot_update_its_endpoint_via_a_new_model(self):
        self.cycle()
        account = self.synced_account()
        account["group_ids"] = [999]
        saved = copy.deepcopy(account["credentials"])
        original = self.config.upstream_base
        self.config = replace(self.config, upstream_base=original + "-v2", upstream_identity_base=original)
        self.fake.healthy_group_ids.clear()
        self.fake.model_health["model-d"] = "failed"
        self.fake.requests.clear()

        report = self.cycle()

        self.assertEqual(account["credentials"], saved)
        self.assertEqual((report["endpoints_updated"], report["models_added"]), (0, 0))
        self.assertTrue(any(warning.get("account_id") == account["id"] for warning in report["warnings"]))
        self.assertFalse(any("credentials" in (body or {}) for _, _, body in self.fake.mutations()))

    def test_kept_route_waits_for_new_models_when_its_key_cannot_be_confirmed(self):
        self.cycle()
        before = copy.deepcopy((self.fake.local_groups, self.fake.accounts))
        state = State(self.config)
        state.data["groups"]["7"]["key_digest"] = "0" * 64  # the account no longer matches the recorded Key
        state.save()
        self.fake.health = "failed"
        self.fake.model_health["model-d"] = "failed"
        self.fake.requests.clear()
        with self.assertLogs("sub2api-sync", "INFO") as logs:
            report = self.cycle()
        self.assertEqual(report["models_added"], 0)
        self.assertIn("「Alpha」#7：上游新增模型 model-d，但无法确认当前使用的 Key，暂不补充", "\n".join(logs.output))
        self.assertEqual(self.fake.mutations(), [])
        self.assertEqual((self.fake.local_groups, self.fake.accounts), before)

    def test_kept_route_whose_account_takes_every_model_only_updates_the_group(self):
        self.cycle()
        group, account = self.synced_group(), self.fake.accounts[0]
        account["credentials"]["model_mapping"] = {}  # an empty mapping lets every model through
        self.fake.health = "failed"
        self.fake.model_health["model-d"] = "failed"
        self.fake.requests.clear()
        self.cycle()
        self.assertEqual(self.fake.mutations(), [
            ("PUT", f"/down/api/v1/admin/groups/{group['id']}",
             {"model_allowlist": {"enabled": True, "models": DECLARED + ["model-d"]}})])
        self.assertEqual(account["credentials"]["model_mapping"], {})

    def test_groups_outside_the_sync_scope_keep_billing_current(self):
        self.fake.healthy_group_ids = {7, 8, 9}
        self.cycle()
        before = {upstream_id: self.routes(self.synced_group(upstream_id), self.synced_account(upstream_id))
                  for upstream_id in (7, 8, 9)}
        # Ranking scope: the kept group gets a full update, the other two only their new rate.
        self.config.sync_limits = {"openai": 1}
        self.fake.rates = {"7": .5, "8": .5, "9": .5}
        report = self.cycle()
        kept, = [row["upstream_id"] for row in report["groups"]]
        self.assertEqual(report["billing_refreshed"], 2)
        for upstream_id in (8, 9):
            self.assertEqual(self.synced_group(upstream_id)["status"], "inactive")
        for upstream_id in (7, 8, 9):
            self.assertEqual(self.synced_group(upstream_id)["rate_multiplier"], .5)
            self.assertEqual(State(self.config).data["groups"][str(upstream_id)]["last_reason"],
                             "healthy_models" if upstream_id == kept else "outside_sync_top_n")
        # Platform scope: every route is kept and billed at the current rate.
        self.config.sync_limits = {"gemini": 0}
        self.fake.rates = {"7": .75, "8": .75, "9": .75}
        report = self.cycle()
        self.assertEqual((report["usable_groups"], report["billing_refreshed"]), (0, 3))
        for upstream_id in (7, 8, 9):
            group, account = self.synced_group(upstream_id), self.synced_account(upstream_id)
            self.assertEqual((group["rate_multiplier"], account["rate_multiplier"]), (.75, .75))
            if upstream_id != kept:
                old_routes = before[upstream_id]
                current_routes = self.routes(group, account)
                self.assertEqual((current_routes[0], current_routes[2]), (old_routes[0], old_routes[2]))
                self.assertEqual((group["status"], account["status"], account["schedulable"]),
                                 ("inactive", "inactive", False))
        # An explicit ID list is an operational scope: groups outside it are not touched at all.
        self.config.sync_limits = {"openai": 0}
        self.config.group_ids = {kept}
        self.fake.rates = {"7": 1.25, "8": 1.25, "9": 1.25}
        self.cycle()
        self.assertEqual({upstream_id: self.synced_group(upstream_id)["rate_multiplier"] for upstream_id in (7, 8, 9)},
                         {upstream_id: 1.25 if upstream_id == kept else .75 for upstream_id in (7, 8, 9)})

    def test_billing_refresh_is_planned_in_preview_and_deferred_when_the_round_halts(self):
        self.cycle()
        group = self.synced_group()
        self.fake.healthy_group_ids = {8}  # 7 is kept as it is; 8 is new
        self.fake.rates["7"] = .5
        self.config.dry_run = True
        self.fake.requests.clear()
        report = self.cycle()
        self.assertIn({"upstream_id": 7, "action": "refresh_billing", "group_fields": ["rate_multiplier"],
                       "account_fields": ["rate_multiplier"]}, report["actions"])
        self.assertEqual(self.fake.mutations(), [])
        self.config.dry_run = False
        self.fake.deny_groups = True  # creating 8 is rejected with 403, which halts the round
        report = self.cycle()
        self.assertTrue(report["errors"])
        self.assertEqual((report["billing_refreshed"], group["rate_multiplier"]), (0, .25))
        self.fake.deny_groups = False
        self.assertEqual(self.cycle()["billing_refreshed"], 1)
        self.assertEqual(group["rate_multiplier"], .5)

    def test_kept_route_without_hall_prices_keeps_its_price_cards(self):
        self.config.price_sync_platforms = {"openai"}
        self.fake.model_prices = {"model-a": {"input_per_million": 1, "output_per_million": 4}}
        self.cycle()
        group = self.synced_group()
        cards = copy.deepcopy(group["model_pricing"])
        providers = self.fake.providers

        def without_alpha():
            snapshot = providers()
            snapshot["items"] = [item for item in snapshot["items"] if item["group_id"] != 7]
            snapshot["total"] = len(snapshot["items"])
            return snapshot

        self.fake.providers = without_alpha
        self.fake.rates["7"] = .5
        self.fake.requests.clear()
        self.cycle()
        self.assertEqual(State(self.config).data["groups"]["7"]["last_reason"], "not_in_provider_hall")
        self.assertEqual([body for _, path, body in self.fake.mutations() if "/groups/" in path],
                         [{"rate_multiplier": .5}])
        self.assertEqual(group["model_pricing"], cards)

    def test_invalid_rate_on_a_kept_route_is_reported_without_writes(self):
        self.cycle()
        self.fake.healthy_group_ids = set()
        for value in ("NaN", -1, "bad"):
            with self.subTest(value=value):
                self.fake.rates = {"7": value}
                self.fake.requests.clear()
                report = self.cycle()
                self.assertEqual([row["upstream_id"] for row in report["errors"]], [7])
                self.assertIn("计费刷新失败", report["errors"][0]["error"])
                self.assertEqual(self.fake.mutations(), [])
                self.assertEqual(self.synced_group()["rate_multiplier"], .25)

    def test_account_concurrency_follows_setting(self):
        Synchronizer(self.config, State(self.config)).cycle()
        self.assertEqual(self.fake.accounts[0]["concurrency"], 100)
        self.config.concurrency = 7
        report = Synchronizer(self.config, State(self.config)).cycle()
        self.assertEqual(self.fake.accounts[0]["concurrency"], 7)
        self.assertEqual(report["concurrency_fixed"], 1)
        self.fake.requests.clear()
        report = Synchronizer(self.config, State(self.config)).cycle()
        self.assertEqual(report["concurrency_fixed"], 0)
        self.assertEqual(self.fake.mutations(), [])

    def test_logs_name_the_upstream_group(self):
        with self.assertLogs("sub2api-sync", "INFO") as logs:
            self.cycle()
        self.assertIn("「Alpha」#7：分组已新建，账号已新建，模型 3", "\n".join(logs.output))
        self.assertNotIn("group=", "\n".join(logs.output))

    def synced_group(self, upstream_id=7):
        local_id = State(self.config).data["groups"][str(upstream_id)]["local_group_id"]
        return next(row for row in self.fake.local_groups if row["id"] == local_id)

    def test_hall_model_prices_become_group_price_cards(self):
        self.fake.model_prices = {"model-a": {"input_per_million": 1, "output_per_million": 4,
                                              "cache_input_per_million": 0.02, "cache_write_per_million": 0}}
        self.assertEqual(self.config.price_sync_platforms, {"deepseek", "zhipu", "kimi"})
        self.cycle()
        group = self.synced_group()
        self.assertNotIn("model_pricing", group)  # openai is not priced by default
        self.config.price_sync_platforms = {"openai"}
        with self.assertLogs("sub2api-sync", "INFO") as logs:
            report = self.cycle()
        self.assertEqual(report["pricing_updated"], 1)
        self.assertIn("模型价格已更新", "\n".join(logs.output))
        card, = group["model_pricing"]
        self.assertEqual((card["models"], card["platform"], card["billing_mode"]), (["model-a"], "openai", "token"))
        self.assertEqual((card["input_price"], card["output_price"], card["cache_read_price"], card["cache_write_price"]),
                         (1e-6, 4e-6, 2e-8, 0.0))
        self.fake.requests.clear()
        self.assertEqual(self.cycle()["pricing_updated"], 0)
        self.assertEqual(self.fake.mutations(), [])  # server-added fields do not cause rewrites
        self.fake.model_prices["model-a"]["input_per_million"] = 1.5
        self.fake.requests.clear()
        self.cycle()
        writes = [body for method, path, body in self.fake.mutations() if path.endswith(f"/admin/groups/{group['id']}")]
        self.assertEqual([sorted(body) for body in writes], [["model_pricing"]])
        self.assertEqual(group["model_pricing"][0]["input_price"], 1.5e-6)
        # Turning the platform off clears the prices this tool wrote, once.
        self.config.price_sync_platforms = set()
        self.cycle()
        self.assertFalse(group["model_pricing"])
        self.fake.requests.clear()
        self.cycle()
        self.assertEqual(self.fake.mutations(), [])

    def test_manual_group_prices_stay_when_price_sync_is_off(self):
        self.cycle()
        group = self.synced_group()
        group["model_pricing"] = [{"models": ["model-a"], "billing_mode": "token", "input_price": 9e-6, "output_price": 9e-6}]
        self.fake.requests.clear()
        self.cycle()
        self.assertEqual(group["model_pricing"][0]["input_price"], 9e-6)
        self.assertEqual(self.fake.mutations(), [])

    def test_price_cards_share_identical_prices_and_skip_incomplete_ones(self):
        flash = {"input_per_million": 1, "output_per_million": 4, "cache_input_per_million": 0.02, "cache_write_per_million": 0}
        prices = {"deepSeek-v4.1-flash-1017": flash, "deepseek-v4.1-flash-1017": {**flash, "input_per_million": 9},
                  "deepseek-flash": flash, "deepseek-v4-pro": {"input_per_million": 4.5, "output_per_million": 13.5},
                  "kimi-k3.1-pro": {"input_per_million": None, "output_per_million": None},
                  "broken": {"input_per_million": -1, "output_per_million": 2}, "unpriced": None}
        models = ["deepSeek-v4.1-flash-1017", "deepseek-v4.1-flash-1017", "deepseek-flash", "deepseek-v4-pro",
                  "kimi-k3.1-pro", "broken", "unpriced", "absent"]
        cards = hall_model_pricing("deepseek", models, prices)
        self.assertEqual([card["models"] for card in cards], [["deepSeek-v4.1-flash-1017", "deepseek-flash"], ["deepseek-v4-pro"]])
        self.assertEqual(cards[1], {"platform": "deepseek", "models": ["deepseek-v4-pro"], "billing_mode": "token",
                                    "input_price": 4.5e-6, "output_price": 1.35e-5})
        stored = {"model_pricing": copy.deepcopy(cards)}
        FakeSites.store_pricing(stored, {"platform": "deepseek"})
        self.assertEqual(changed_fields(stored, {"model_pricing": cards}), {})
        self.assertEqual(changed_fields({"model_pricing": None}, {"model_pricing": []}), {})

    def test_hall_stats_end_the_description_and_refresh_in_place(self):
        hall = {"summary_range": "1h", "user_latency_ms": 3240.7, "summary_tps": 37.6,
                "success_rates": {"1h": 0.9912}, "range_cache": {"ready": True, "stale": False, "cache_hit_rate": 0.8096}}
        self.fake.groups[0]["description"] = "upstream note"
        self.fake.provider_overrides[7] = hall
        report = self.cycle()
        group = self.synced_group()
        marker = report["groups"][0]["marker"]
        self.assertEqual(group["description"],
                         f"{marker}\nupstream note\n供应商大厅 1h：延迟 3.2s · 缓存 81% · TPS 38 · 成功率 99%")
        self.assertEqual(report["groups"][0]["stats"], "延迟 3.2s · 缓存 81% · TPS 38 · 成功率 99%")
        self.fake.requests.clear()
        self.cycle()
        self.assertEqual(self.fake.mutations(), [])  # unchanged measurements are not rewritten
        hall["user_latency_ms"] = 12100
        hall["range_cache"]["stale"] = True
        self.fake.requests.clear()
        with self.assertLogs("sub2api-sync", "INFO") as logs:
            report = self.cycle()
        writes = [body for method, path, body in self.fake.mutations() if path.endswith(f"/admin/groups/{group['id']}")]
        self.assertEqual(writes, [{"description": f"{marker}\nupstream note\n供应商大厅 1h：延迟 12.1s · 缓存 — · TPS 38 · 成功率 99%"}])
        self.assertEqual(next(action for action in report["actions"] if action.get("upstream_id") == 7)["group_result"], "refreshed")
        self.assertIn("分组指标已刷新", "\n".join(logs.output))
        # A hall without measurements leaves only the marker and the upstream description.
        self.fake.provider_overrides.clear()
        self.cycle()
        self.assertEqual(group["description"], f"{marker}\nupstream note")

    def test_hall_stats_ignore_missing_and_invalid_measurements(self):
        self.assertEqual(stats_text(hall_stats({})), "")
        stats = hall_stats({"user_latency_ms": 0, "summary_tps": True, "success_rates": {"1h": 1.5},
                            "runtime_cache_1h": {"ready": True, "cache_hit_rate": 0.5},
                            "range_cache": {"ready": True, "cache_hit_rate": 0.9}})  # range data needs summary_range
        self.assertEqual(stats, {"latency_ms": None, "cache_hit_rate": 0.5, "tps": None, "success_rate": None})
        self.assertEqual(stats_text(stats), "延迟 — · 缓存 50% · TPS — · 成功率 —")
        self.assertIsNone(hall_stats({"runtime_cache_1h": {"cache_hit_rate": 0.5}})["cache_hit_rate"])  # not ready

    def test_progress_reports_each_group_and_the_pending_request(self):
        events = []

        class Recorder(logging.Handler):
            def emit(self, record):
                events.append(getattr(record, "progress", None) or {"request": record.request})

        recorder = Recorder()
        PROGRESS.addHandler(recorder)
        PROGRESS.setLevel(logging.INFO)
        self.addCleanup(PROGRESS.setLevel, logging.NOTSET)
        self.addCleanup(PROGRESS.removeHandler, recorder)
        self.cycle()
        steps = [event for event in events if "step" in event]
        self.assertEqual(steps[0]["step"], "读取上游分组与专属倍率")
        self.assertIn({"step": "同步分组 「Alpha」#7", "done": 1, "total": 1}, steps)
        requests = [event["request"] for event in events if "request" in event]
        self.assertIn("本地 POST /admin/groups", requests)
        self.assertIsNone(requests[-1])  # cleared once the response arrived

    def test_every_sync_fixes_concurrency_of_disabled_accounts_but_not_unrelated_ones(self):
        self.cycle()
        owned = self.fake.accounts[0]
        owned["status"] = "inactive"  # Manually disabled on the target site.
        self.fake.health = "failed"
        self.cycle()
        self.assertEqual(owned["status"], "inactive")
        self.fake.accounts.append({"id": 500, "name": "Manual", "notes": "hand-made", "platform": "openai",
                                   "type": "apikey", "credentials": {}, "status": "active", "concurrency": 3})
        self.config.concurrency = 9
        report = self.cycle()
        self.assertEqual(owned["concurrency"], 9)
        self.assertEqual(owned["status"], "inactive")  # only the concurrency is corrected
        self.assertEqual(self.fake.accounts[-1]["concurrency"], 3)
        self.assertIn({"action": "concurrency", "account_id": owned["id"], "from": 100, "to": 9}, report["actions"])
        self.assertEqual(report["concurrency_fixed"], 1)

    def test_key_rate_limit_stops_before_creating_an_empty_local_group(self):
        self.fake.key_limit = True
        report = self.cycle()
        self.assertTrue(report["errors"])
        self.assertEqual(len(self.fake.local_groups), 1)
        self.assertEqual(self.fake.accounts, [])

    def test_zero_key_creation_budget_marks_group_pending(self):
        self.config.max_new_keys = 0
        report = self.cycle()
        self.assertEqual(report["pending"], 1)
        self.assertEqual(report["errors"], [])
        self.assertEqual(self.fake.mutations(), [])

    def test_short_rate_limit_recovers_without_duplicate_resources(self):
        self.config.rate_limit_retries = 1
        self.fake.transient_key_limits = 1
        with patch("sync_sub2api.time.sleep") as sleep:
            report = self.cycle()
        self.assertEqual(report["errors"], [])
        self.assertEqual(len(self.fake.keys), 1)
        self.assertEqual(len(self.fake.accounts), 1)
        self.assertEqual(len(self.fake.local_groups), 2)
        sleep.assert_called_once_with(60)

    def test_hourly_key_limit_keeps_updating_existing_groups_and_reports_pending(self):
        self.fake.groups = [{"id": 8, "name": "Existing", "platform": "openai",
                             "status": "active", "rate_multiplier": 0.5}]
        self.fake.healthy_group_ids = {8}
        self.cycle()
        self.fake.groups.append({"id": 7, "name": "New", "platform": "openai",
                                 "status": "active", "rate_multiplier": 0.2})
        self.fake.healthy_group_ids = {7, 8}
        self.fake.model_health["model-d"] = "failed"  # newly declared by the upstream group
        self.fake.hourly_key_limit = True
        self.config.rate_limit_retries = 2
        with patch("sync_sub2api.time.sleep") as sleep:
            report = self.cycle()
        self.assertEqual(report["errors"], [])
        self.assertEqual(report["pending"], 1)
        self.assertEqual(len(report["warnings"]), 1)
        self.assertEqual(self.fake.local_groups[-1]["model_allowlist"]["models"], DECLARED + ["model-d"])
        self.assertEqual(len(self.fake.keys), 1)
        sleep.assert_not_called()

    def test_key_count_limit_defers_new_routes_and_continues_updating_existing_ones(self):
        self.fake.healthy_group_ids = {8}
        self.cycle()
        group_id, account_id, key_id = (self.fake.local_groups[-1]["id"],
                                       self.fake.accounts[0]["id"], self.fake.keys[0]["id"])
        self.fake.healthy_group_ids = {7, 8, 9}
        self.fake.model_health["model-d"] = "failed"  # newly declared by the upstream group
        self.fake.key_count_limit = True
        self.fake.requests.clear()
        report = self.cycle()
        self.assertEqual(report["errors"], [])
        self.assertEqual(report["pending"], 2)
        self.assertEqual(len(report["warnings"]), 1)
        self.assertIn("API_KEY_COUNT_EXCEEDED", report["warnings"][0]["warning"])
        self.assertNotIn("权限", report["warnings"][0]["warning"])
        self.assertEqual(self.fake.local_groups[-1]["model_allowlist"]["models"], DECLARED + ["model-d"])
        self.assertEqual((len(self.fake.local_groups), len(self.fake.accounts), len(self.fake.keys)), (2, 1, 1))
        self.assertEqual((self.fake.local_groups[-1]["id"], self.fake.accounts[0]["id"], self.fake.keys[0]["id"]),
                         (group_id, account_id, key_id))
        attempts = [path for method, path, _ in self.fake.requests if method == "POST" and path.endswith("/keys")]
        self.assertEqual(len(attempts), 1)
        self.assertEqual(State(self.config).data["groups"]["7"]["last_reason"], "pending_upstream_key")
        self.assertFalse(APIError(403, "PUT", "/admin/groups/1", "API_KEY_COUNT_EXCEEDED").key_creation_limited)

    def test_reuses_unselected_owned_key_and_deactivates_surplus_routes_at_platform_limit(self):
        self.cycle()
        old_group, old_account, old_key = self.fake.local_groups[-1], self.fake.accounts[-1], self.fake.keys[-1]
        old_key["status"] = "inactive"  # old local routes may have already retired their upstream Key
        self.config.sync_limits = {"openai": 1}
        self.fake.healthy_group_ids = {8}
        self.fake.key_count_limit = True
        self.fake.requests.clear()

        report = self.cycle()

        target_id = Synchronizer(self.config, State(self.config)).target_id
        self.assertEqual((report["pending"], report["reused_upstream_keys"], report["deactivated_surplus"]), (0, 1, 1))
        self.assertEqual(len(self.fake.keys), 1)
        self.assertEqual((old_key["group_id"], old_key["name"]),
                         (8, f"sub2api-sync-{target_id}-g8"))
        self.assertEqual(old_key["status"], "active")
        new_account = self.synced_account(8)
        self.assertEqual(new_account["credentials"]["api_key"], old_account["credentials"]["api_key"])
        self.assertEqual((self.synced_group(8)["status"], old_group["status"]), ("active", "inactive"))
        self.assertEqual((old_account["status"], old_account["schedulable"]), ("inactive", False))
        # Old local group and account must be deactivated BEFORE its upstream key is rebound to another group.
        group_disable_idx = next(i for i, (m, p, b) in enumerate(self.fake.requests)
                                 if m == "PUT" and p == f"/down/api/v1/admin/groups/{old_group['id']}"
                                 and b == {"status": "inactive"})
        account_disable_idx = next(i for i, (m, p, b) in enumerate(self.fake.requests)
                                   if m == "PUT" and p == f"/down/api/v1/admin/accounts/{old_account['id']}"
                                   and b == {"status": "inactive"})
        key_rebind_idx = next(i for i, (m, p, _) in enumerate(self.fake.requests)
                              if m == "PUT" and p == f"/up/api/v1/keys/{old_key['id']}")
        self.assertLess(group_disable_idx, key_rebind_idx)
        self.assertLess(account_disable_idx, key_rebind_idx)
        self.assertEqual(State(self.config).data["groups"]["7"]["last_reason"], "no_healthy_models")
        self.assertFalse(any(method == "POST" and path.endswith("/keys")
                             for method, path, _ in self.fake.requests))

    def test_does_not_hijack_unmanaged_or_other_target_keys(self):
        self.cycle()
        self.fake.keys[0]["status"] = "revoked"
        self.fake.keys.insert(0, {"id": 1, "name": "unused-spare", "group_id": 99,
                                  "status": "active", "key": "sk-unused-spare", "quota": 0,
                                  "quota_used": 0})
        self.fake.keys.insert(1, {"id": 2, "name": "sub2api-sync-othertarget0-g99", "group_id": 99,
                                  "status": "active", "key": "sk-other-target", "quota": 0,
                                  "quota_used": 0})
        self.config.sync_limits = {"openai": 1}
        self.fake.healthy_group_ids = {8}
        self.fake.key_count_limit = True
        self.fake.requests.clear()

        report = self.cycle()

        self.assertEqual((report["pending"], report["reused_upstream_keys"]), (1, 0))
        self.assertEqual((self.fake.keys[0]["name"], self.fake.keys[0]["group_id"]), ("unused-spare", 99))
        self.assertEqual((self.fake.keys[1]["name"], self.fake.keys[1]["group_id"]), ("sub2api-sync-othertarget0-g99", 99))
        self.assertEqual(self.synced_group(7)["status"], "active")  # replacement pending: keep old route

    def test_prefers_inactive_owned_key_before_deactivating_active_surplus(self):
        self.cycle()
        target_id = Synchronizer(self.config, State(self.config)).target_id
        self.fake.keys.append({"id": 99, "name": f"sub2api-sync-{target_id}-g99", "group_id": 99,
                               "status": "inactive", "key": "sk-owned-idle", "quota": 0,
                               "quota_used": 0})
        self.config.sync_limits = {"openai": 1}
        self.fake.healthy_group_ids = {8}
        self.fake.key_count_limit = True
        self.fake.requests.clear()

        report = self.cycle()

        self.assertEqual((report["pending"], report["reused_upstream_keys"], report["deactivated_surplus"]), (0, 1, 1))
        idle_key = next(k for k in self.fake.keys if k["id"] == 99)
        self.assertEqual((idle_key["name"], idle_key["group_id"], idle_key["status"]),
                         (f"sub2api-sync-{target_id}-g8", 8, "active"))
        self.assertEqual(self.synced_account(8)["credentials"]["api_key"], "sk-owned-idle")
        # Active group 7 was only deactivated AFTER group 8 succeeded with the idle key.
        old_group = self.synced_group(7)
        key_rebind_idx = next(i for i, (m, p, _) in enumerate(self.fake.requests)
                              if m == "PUT" and p == "/up/api/v1/keys/99")
        group_disable_idx = next(i for i, (m, p, b) in enumerate(self.fake.requests)
                                 if m == "PUT" and p == f"/down/api/v1/admin/groups/{old_group['id']}"
                                 and b == {"status": "inactive"})
        self.assertLess(key_rebind_idx, group_disable_idx)
        self.assertEqual(self.synced_group(7)["status"], "inactive")

    def test_key_rebind_verifies_server_response_and_rejects_unapplied_group_change(self):
        self.cycle()
        target_id = Synchronizer(self.config, State(self.config)).target_id
        self.fake.keys.append({"id": 99, "name": f"sub2api-sync-{target_id}-g99", "group_id": 99,
                               "status": "inactive", "key": "sk-owned-idle", "quota": 0,
                               "quota_used": 0})
        self.config.sync_limits = {"openai": 1}
        self.fake.healthy_group_ids = {8}
        self.fake.key_count_limit = True
        original_handle = self.fake.handle

        def ignore_key_group_update(method, raw_path, headers, body):
            if method == "PUT" and raw_path == "/up/api/v1/keys/99":
                body = {k: v for k, v in body.items() if k != "group_id"}
            return original_handle(method, raw_path, headers, body)

        with patch.object(self.fake, "handle", side_effect=ignore_key_group_update):
            report = self.cycle()

        self.assertTrue(report["errors"])
        self.assertIn("未完成 Key #99", report["errors"][0]["error"])
        self.assertEqual(self.synced_group(7)["status"], "active")  # replacement failed: keep old route
        self.assertFalse(any(":8]" in (g.get("description") or "") for g in self.fake.local_groups))

    def test_surplus_deactivation_runs_below_limit_unless_probe_refresh_pending(self):
        self.fake.healthy_group_ids = {7, 8, 9}
        self.cycle()
        self.config.sync_limits = {"openai": 2}
        # Only 1 channel is healthy while another is waiting on probe refresh -> keep surplus routes.
        self.fake.healthy_group_ids = {7}
        self.fake.provider_overrides[8] = {"probe_expires_at": iso_after(-30)}
        report = self.cycle()
        self.assertEqual(report["deactivated_surplus"], 0)
        self.assertEqual(self.synced_group(8)["status"], "active")
        self.assertEqual(self.synced_group(9)["status"], "active")
        # Once no probe refresh is pending (only genuinely unhealthy channels remain), surplus retires cleanly.
        self.fake.provider_overrides.clear()
        report = self.cycle()
        self.assertEqual(report["deactivated_surplus"], 2)
        self.assertEqual(self.synced_group(7)["status"], "active")
        self.assertEqual(self.synced_group(8)["status"], "inactive")
        self.assertEqual(self.synced_group(9)["status"], "inactive")
        self.assertEqual(State(self.config).data["groups"]["8"]["last_reason"], "no_healthy_models")

    def test_does_not_steal_key_of_later_selected_group_after_state_loss(self):
        self.fake.healthy_group_ids = {7, 9}
        self.cycle()
        # Lose state.json so key ownership for group 9 must be discovered from key name/group_id.
        self.config.state_file.unlink()
        self.fake.healthy_group_ids = {8, 9}  # rank order: 8 before 9; 7 is surplus
        self.config.sync_limits = {"openai": 2}
        self.fake.key_count_limit = True
        key9_id = next(k["id"] for k in self.fake.keys if k["group_id"] == 9)
        key7_id = next(k["id"] for k in self.fake.keys if k["group_id"] == 7)

        report = self.cycle()

        self.assertEqual((report["pending"], report["reused_upstream_keys"]), (0, 1))
        self.assertEqual(next(k["group_id"] for k in self.fake.keys if k["id"] == key9_id), 9)
        self.assertEqual(next(k["group_id"] for k in self.fake.keys if k["id"] == key7_id), 8)
        self.assertEqual(self.synced_group(7)["status"], "inactive")
        self.assertEqual(self.synced_group(8)["status"], "active")
        self.assertEqual(self.synced_group(9)["status"], "active")

    def test_expired_session_refreshes_and_persists_rotated_token(self):
        state = State(self.config)
        state.data["sessions"]["upstream"] = {
            "api_url": self.config.upstream_api, "email": self.config.upstream_email,
            "access_token": "expired", "refresh_token": "up-refresh"}
        state.save()
        self.cycle()
        self.assertEqual(self.fake.refreshes, 1)
        self.assertEqual(self.fake.logins, 0)
        self.assertEqual(State(self.config).data["sessions"]["upstream"]["refresh_token"], "rotated-refresh")

    def test_client_uses_rotated_session_only_while_configured_tokens_match(self):
        for role in ("upstream", "target"):
            with self.subTest(role=role):
                config = replace(self.config, **{role + "_access_token": "old-access", role + "_refresh_token": "old-refresh"})
                state = State(config)
                client = Client(config, state, role)
                client._save_session({"access_token": "rotated-access", "refresh_token": "rotated-refresh"})
                cached = State(config).data["sessions"][role]
                self.assertEqual(cached["config_token_digest"], hashlib.sha256(b"old-access|old-refresh").hexdigest())
                reused = Client(config, State(config), role)
                self.assertEqual((reused.access_token, reused.refresh_token), ("rotated-access", "rotated-refresh"))

                config = replace(config, **{role + "_access_token": "new-access", role + "_refresh_token": "new-refresh"})
                replacement = Client(config, State(config), role)

                self.assertEqual((replacement.access_token, replacement.refresh_token), ("new-access", "new-refresh"))

    def test_pagination_reads_all_keys_before_reusing_existing_named_key(self):
        synchronizer = Synchronizer(self.config, State(self.config))
        name = f"sub2api-sync-{synchronizer.target_id}-g7"
        self.fake.keys = [{"id": index, "name": f"other-{index}", "group_id": 8,
                           "status": "active", "key": "sk-other"} for index in range(1, 102)]
        self.fake.keys.append({"id": 102, "name": name, "group_id": 7,
                               "status": "active", "key": "sk-owned", "quota": 0})
        report = self.cycle()
        self.assertEqual(report["new_upstream_keys"], 0)
        self.assertEqual(len(self.fake.keys), 102)

    def test_group_scope_does_not_disable_other_previously_synced_groups(self):
        self.cycle()
        self.config.group_ids = {8}
        self.cycle()
        self.assertEqual(self.fake.local_groups[-1]["status"], "active")

    def test_explicit_group_scope_limits_endpoint_updates_for_preserved_routes(self):
        self.fake.healthy_group_ids = {7, 8}
        self.assertEqual(self.cycle()["errors"], [])
        original = self.config.upstream_base
        self.config = replace(self.config, upstream_base=original + "-v2", upstream_identity_base=original, group_ids={8})
        self.fake.healthy_group_ids.clear()
        self.fake.requests.clear()

        report = self.cycle()

        scoped, unscoped = self.synced_account(8), self.synced_account(7)
        self.assertEqual((report["errors"], report["warnings"], report["endpoints_updated"]), ([], [], 1))
        self.assertEqual(scoped["credentials"]["base_url"], self.config.upstream_base)
        self.assertEqual(unscoped["credentials"]["base_url"], original)
        self.assertEqual([entry["account_id"] for entry in report["actions"] if entry["action"] == "update_upstream_base"],
                         [scoped["id"]])

    def test_state_identity_prevents_cross_site_mapping_reuse(self):
        self.cycle()
        self.config.target_base = "http://other.example"
        self.config.target_api = "http://other.example/api/v1"
        with self.assertRaises(SyncError):
            State(self.config)

    def test_error_messages_and_reports_do_not_include_api_keys_or_passwords(self):
        self.fake.deny_groups = True
        report = self.cycle()
        serialized = json.dumps(report)
        for secret in ("test-password", "test-admin-key", self.fake.keys[0]["key"], "up-token"):
            self.assertNotIn(secret, serialized)

    def test_target_identity_preserves_target_id_state_and_reuses_keys_across_url_change(self):
        self.cycle()
        original_target = self.config.target_base
        original_target_id = Synchronizer(self.config, State(self.config)).target_id
        self.assertEqual(len(self.fake.keys), 1)
        old_group = self.synced_group(7)
        old_account = self.synced_account(7)
        old_group["status"] = "inactive"
        old_account.update(status="inactive", schedulable=False)

        self.config = replace(self.config, target_base=original_target + "-lan", target_identity_base=original_target)
        self.fake.healthy_group_ids = {8}
        self.fake.key_count_limit = True
        self.fake.requests.clear()

        report = self.cycle()
        self.assertEqual(Synchronizer(self.config, State(self.config)).target_id, original_target_id)
        self.assertEqual((report["errors"], report["pending"], report["reused_upstream_keys"]), ([], 0, 1))
        self.assertEqual(len(self.fake.keys), 1)
        self.assertEqual(self.fake.keys[0]["name"], f"sub2api-sync-{original_target_id}-g8")
        self.assertFalse(any(m == "POST" and p.endswith("/keys") for m, p, _ in self.fake.requests))

    def test_reuses_key_from_inactive_group_with_orphaned_active_account(self):
        self.fake.healthy_group_ids = {7}
        self.cycle()
        old_group = self.synced_group(7)
        old_account = self.synced_account(7)
        # User manually disabled only the local group while leaving its forwarding account active.
        old_group["status"] = "inactive"
        self.config.sync_limits = {"openai": 0}
        self.fake.healthy_group_ids = {8}
        self.fake.key_count_limit = True
        self.fake.requests.clear()

        report = self.cycle()
        self.assertEqual((report["errors"], report["pending"], report["reused_upstream_keys"]), ([], 0, 1))
        self.assertEqual((old_account["status"], old_account["schedulable"]), ("inactive", False))
        self.assertEqual(len(self.fake.keys), 1)
        self.assertEqual(self.fake.keys[0]["group_id"], 8)

        # If the active account is ALSO bound to another active group (id=1), it must NOT be reclaimed
        # on EITHER an uncapped OR a capped platform (F4).
        group8 = self.synced_group(8)
        acct8 = self.synced_account(8)
        group8["status"] = "inactive"
        acct8["group_ids"] = [group8["id"], 1]  # group #1 is active manual group
        self.fake.healthy_group_ids = {9}
        for limit in (0, 1):
            with self.subTest(limit=limit):
                self.config.sync_limits = {"openai": limit}
                report2 = self.cycle()
                self.assertEqual((report2["pending"], report2["reused_upstream_keys"]), (1, 0))
                self.assertEqual(acct8["status"], "active")
                self.assertEqual(self.fake.keys[0]["group_id"], 8)

        # F3: an owned Key currently pointing on upstream at an active reserved group (even with a stale name)
        # must NEVER be reclaimed.
        group8["status"] = "active"
        acct8["group_ids"] = [group8["id"]]
        self.fake.keys[0]["name"] = f"sub2api-sync-{Synchronizer(self.config, State(self.config)).target_id}-g7"
        self.fake.keys[0]["group_id"] = 8
        state_f3 = State(self.config)
        state_f3.data["groups"]["7"] = {"local_group_id": old_group["id"], "upstream_key_id": self.fake.keys[0]["id"]}
        state_f3.data["groups"]["8"].pop("upstream_key_id", None)
        state_f3.save()
        self.config.sync_limits = {"openai": 0}
        self.fake.healthy_group_ids = {9}
        report3 = self.cycle()
        self.assertEqual((report3["pending"], report3["reused_upstream_keys"]), (1, 0))
        self.assertEqual(self.fake.keys[0]["group_id"], 8)

    def test_live_group_activation_and_concurrent_binding_protect_shared_accounts(self):
        # F4a: group 8 starts inactive while group 7's account is shared with [group7, group8].
        # In a capped sync activating group 8, surplus cleanup for group 7 must see group 8's live
        # active status and preserve the shared account.
        self.fake.healthy_group_ids = {7, 8}
        self.cycle()
        group7, acct7 = self.synced_group(7), self.synced_account(7)
        group8 = self.synced_group(8)
        group8["status"] = "inactive"
        acct7["group_ids"] = [group7["id"], group8["id"]]
        self.config.sync_limits = {"openai": 1}
        self.fake.healthy_group_ids = {8}
        report = self.cycle()
        self.assertEqual(report["errors"], [])
        self.assertEqual(group8["status"], "active")
        self.assertEqual(group7["status"], "inactive")
        self.assertEqual((acct7["status"], acct7["schedulable"]), ("active", True))

        # F4b: on the inactive-group orphan key reclamation path, if a concurrent binding to active
        # group #1 is added AFTER initial inventory read, live re-check must abort reclamation and
        # keep the account active and its Key bound to group 7.
        self.fake.key_count_limit = True
        self.config.sync_limits = {"openai": 0}
        acct7["group_ids"] = [group7["id"]]
        original_handle = self.fake.handle
        injected = False

        def handle_with_concurrent_bind(method, path, headers, body):
            nonlocal injected
            if not injected and method == "GET" and path == f"/down/api/v1/admin/accounts/{acct7['id']}":
                injected = True
                acct7["group_ids"] = [group7["id"], 1]
            return original_handle(method, path, headers, body)

        self.fake.healthy_group_ids = {9}
        with patch.object(self.fake, "handle", side_effect=handle_with_concurrent_bind):
            report2 = self.cycle()
        self.assertTrue(injected)
        self.assertEqual((report2["pending"], report2["reused_upstream_keys"]), (1, 0))
        self.assertEqual((acct7["status"], acct7["schedulable"]), ("active", True))
        key7 = next(row for row in self.fake.keys if row["group_id"] == 7)
        self.assertEqual(key7["group_id"], 7)

    def test_foreign_key_prefix_detection_suggests_https_and_allows_prefix_claim(self):
        # Upstream already holds Keys created under https://<target> while fresh install points at http://<target>.
        https_api = self.config.target_api.replace("http://", "https://", 1)
        https_tid = hashlib.sha256(https_api.encode()).hexdigest()[:12]
        self.fake.keys.append({
            "id": 901, "name": f"sub2api-sync-{https_tid}-g7", "group_id": 7,
            "status": "active", "key": "sk-foreign-https-key-901", "quota": 0, "quota_used": 0,
        })
        self.fake.key_count_limit = True
        self.fake.healthy_group_ids = {8}
        report = self.cycle()
        self.assertEqual(report["pending"], 1)
        foreign = report.get("foreign_key_prefixes") or []
        self.assertEqual(len(foreign), 1)
        self.assertEqual(foreign[0]["target_id"], https_tid)
        self.assertEqual(foreign[0]["keys"], 1)
        self.assertEqual(foreign[0]["suggested_identity_base"], self.config.target_base.replace("http://", "https://", 1))

        # Adopting the 12-hex target_key_prefix immediately reuses the foreign upstream Key without knowing the URL.
        self.config.target_key_prefix = https_tid
        report2 = self.cycle()
        self.assertEqual((report2["pending"], report2["reused_upstream_keys"]), (0, 1))
        self.assertEqual(self.fake.keys[0]["group_id"], 8)
        self.assertEqual(self.fake.keys[0]["name"], f"sub2api-sync-{https_tid}-g8")

    def test_invalid_rate_is_rejected_before_any_mutation(self):
        for value in ("NaN", "Infinity", -1, "bad"):
            self.fake.requests.clear()
            self.fake.rates = {"7": value}
            with self.assertRaises(SyncError):
                self.cycle()
            self.assertEqual(self.fake.mutations(), [])


if __name__ == "__main__":
    unittest.main()
