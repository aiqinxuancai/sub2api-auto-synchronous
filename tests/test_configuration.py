"""Configuration file authority, migration, encrypted secrets and atomic persistence."""

import hashlib
import json
import os
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from relaydesk.rules import CADENCE, new_rule
from relaydesk.service import Service, default_settings
from relaydesk.storage import Store
from sync_sub2api import Config, State, SyncError, main, write_private_json


class ConfigurationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)

    def tearDown(self):
        self.temp.cleanup()

    def test_fresh_install_ignores_environment_and_dotenv_and_creates_file(self):
        (self.root / ".env").write_text("invalid dotenv line", encoding="utf-8")
        with patch.dict(os.environ, {"UPSTREAM_BASE_URL": "https://environment.invalid", "UPSTREAM_EMAIL": "env@example.com",
                                    "TARGET_ADMIN_API_KEY": "environment-key", "SYNC_INTERVAL_SECONDS": "1"}):
            service = Service(self.root / "data", start_scheduler=False)
            try:
                config = service.public_config()
                self.assertEqual(config["upstream_base"], "https://upstream.example.com")
                self.assertEqual(config["upstream_identity_base"], "")
                self.assertEqual(config["upstream_email"], "")
                self.assertFalse(config["sync_enabled"])
                self.assertFalse(config["secrets_set"]["target_admin_api_key"])
                self.assertEqual(config["interval_minutes"], 30)
                self.assertTrue((self.root / "data/config.json").is_file())
            finally:
                service.close()

    def test_web_and_cli_keep_the_legacy_profile_and_normalize_identity(self):
        values = default_settings()
        values.update(upstream_base="https://up.example.org/", upstream_email="up@example.org",
                      target_base="https://local.example.org/")
        del values["upstream_identity_base"]
        legacy_profile = hashlib.sha256(b"https://up.example.org|up@example.org|https://local.example.org").hexdigest()[:16]
        legacy_file = self.root / "profiles" / legacy_profile / "state.json"
        legacy_state = {"version": 1, "identity": {"upstream_email": "up@example.org",
                        "upstream_api": "https://up.example.org/api/v1", "target_api": "https://local.example.org/api/v1"},
                        "groups": {"1": {"local_group_id": 4}}, "sessions": {}}
        write_private_json(legacy_file, legacy_state)
        self.assertEqual(Config.from_web(values, self.root).state_file, legacy_file)
        Store(self.root).put("config", values)
        service = Service(self.root, start_scheduler=False)
        try:
            self.assertEqual(service.public_config()["upstream_identity_base"], "")
            self.assertEqual(service.config().state_file, legacy_file)
            saved = service.save_config({"upstream_base": "https://replacement.example.org/api/v1/",
                                         "upstream_identity_base": "  https://up.example.org/api/v1/  "})
            self.assertEqual(saved["upstream_identity_base"], "https://up.example.org")
            self.assertEqual(saved["upstream_base"], "https://replacement.example.org")
        finally:
            service.close()
        restarted = Service(self.root, start_scheduler=False)
        try:
            config = Config.from_web(restarted.store.get("config"), self.root)
            self.assertEqual(config.state_file, legacy_file)
            self.assertEqual(config.upstream_identity_api, "https://up.example.org/api/v1")
            self.assertEqual(config.upstream_api, "https://replacement.example.org/api/v1")
            self.assertEqual(State(config).data, legacy_state)
        finally:
            restarted.close()

    def test_api_suffix_legacy_profile_requires_matching_state_and_survives_normalized_config(self):
        values = {**default_settings(), "upstream_base": "https://old.example.org/api/v1/",
                  "upstream_email": "up@example.org", "target_base": "https://local.example.org/api/v1/"}
        del values["upstream_identity_base"]
        canonical = Config.from_web(values, self.root)
        legacy_identity = "https://old.example.org/api/v1|up@example.org|https://local.example.org/api/v1"
        legacy_profile = hashlib.sha256(legacy_identity.encode()).hexdigest()[:16]
        legacy_state_file = self.root / "profiles" / legacy_profile / "state.json"
        state = State(canonical).data
        state["groups"]["7"] = {"local_group_id": 11}
        invalid_states = ({**state, "version": 2}, {**state, "groups": []}, {**state, "sessions": None},
                          {**state, "identity": {**state["identity"], "upstream_email": "other"}})
        for invalid in invalid_states:
            with self.subTest(invalid=invalid):
                write_private_json(legacy_state_file, invalid)
                self.assertEqual(Config.from_web(values, self.root).state_file, canonical.state_file)
        write_private_json(legacy_state_file, state)
        config = Config.from_web(values, self.root)
        self.assertEqual(config.state_file, legacy_state_file)
        self.assertEqual(config.report_file, legacy_state_file.with_name("report.json"))
        self.assertEqual(State(config).data, state)
        State(canonical).save()
        # An empty canonical state file (0 routes) must not hide the populated legacy /api/v1 profile.
        self.assertEqual(Config.from_web(values, self.root).state_file, legacy_state_file)
        populated_canonical = State(canonical)
        populated_canonical.data["groups"]["9"] = {"local_group_id": 22}
        populated_canonical.save()
        self.assertEqual(Config.from_web(values, self.root).state_file, canonical.state_file)
        canonical.state_file.unlink()

        Store(self.root).put("config", values)
        service = Service(self.root, start_scheduler=False)
        self.addCleanup(service.close)
        service.save_config({})
        self.assertEqual(service.config().state_file, legacy_state_file)
        service.save_config({"upstream_base": "https://new.example.org", "upstream_site_mode": "same_site"})
        self.assertEqual(service.config().state_file, legacy_state_file)
        self.assertEqual(State(service.config()).data, state)

    def test_domain_switch_keeps_cache_profile_and_reschedules_sync_and_rules(self):
        service = Service(self.root, start_scheduler=False)
        self.addCleanup(service.close)
        rules = [new_rule("low_cost", "openai", enabled=True), new_rule("best_source", "openai")]
        initial = "https://up.example.org"
        service.save_config({"upstream_base": initial, "upstream_email": "up@example.org", "sync_enabled": True,
                             "stable_groups": rules})
        initial_path = service.config().state_file
        state = State(service.config())
        state.data["groups"]["1"] = {"upstream_key_id": 9}  # Enough history to keep the profile.
        state.save()
        original_identity = service.upstream_identity_info()
        self.assertTrue(original_identity["has_routes"])
        self.assertEqual(service._state_route_counts(initial_path), (0, 0))
        kept = {"report": {"at": "original"}, "groups": [{"id": 4}], "users": [{"id": 2}],
                "connection_target": {"ok": True}, "low_cost:openai": {"local_group_id": 6},
                "best_source:openai": {"local_group_id": 7}}
        for key, value in kept.items():
            service.store.put(key, value)
        for index, (url, mode) in enumerate((("https://up-v2.example.org", None), ("https://up-v3.example.org", "same_site"),
                                             (initial, None)), 1):
            with self.subTest(url=url):
                service.store.put("connection_upstream", {"ok": True})
                changes = {"upstream_base": url}
                if mode:
                    changes["upstream_site_mode"] = mode
                submitted = dict(changes)
                with patch("relaydesk.service.time.time", return_value=1730000000 + index):
                    saved = service.save_config(changes)
                self.assertEqual(changes, submitted)
                self.assertEqual(saved["upstream_identity_base"], initial if url != initial else "")
                self.assertNotIn("upstream_site_mode", saved)
                self.assertEqual(service.config().state_file, initial_path)
                self.assertEqual(service.upstream_identity_info()["source_id"], original_identity["source_id"])
                self.assertIsNone(service.store.get("connection_upstream"))
                for key, value in kept.items():
                    self.assertEqual(service.store.get(key), value)
                self.assertEqual(service.store.get("sync_schedule"), {"next_run": 1730000000 + index})
                for rule in rules:
                    self.assertEqual(service.store.get(f"{rule['strategy']}:openai_schedule"),
                                     {entry: 1730000000 + index for _, entry, _ in CADENCE[rule["strategy"]]})

    def test_new_site_and_connection_identity_changes_isolate_profiles(self):
        for reason, change in (("new_site", {"upstream_base": "https://different.example.org", "upstream_site_mode": "new_site"}),
                               ("email", {"upstream_email": "other@example.org"}),
                               ("target", {"target_base": "https://UP.example.org:443/api/v1/", "target_site_mode": "new_site"})):
            with self.subTest(reason=reason):
                service = Service(self.root / reason, start_scheduler=False)
                try:
                    service.save_config({"upstream_base": "https://up-v2.example.org", "upstream_email": "up@example.org",
                                         "upstream_identity_base": "https://up.example.org",
                                         "stable_groups": [new_rule("low_cost", "openai")]})
                    original = service.config().state_file
                    old_state = State(service.config())
                    old_state.data["groups"]["1"] = {"local_group_id": 4}
                    old_state.save()
                    for key, value in {"report": {"at": "old"}, "groups": [{"id": 4}], "users": [{"id": 2}],
                                       "connection_target": {"ok": True}, "low_cost:openai": {"local_group_id": 6},
                                       "low_cost:openai_schedule": {"next_rank": 99}, "quota_retry": {"retry_at": 99}}.items():
                        service.store.put(key, value)
                    quota = {**service.store.get("quota_rule"), "enabled": True, "user_ids": [2]}
                    service.store.put("quota_rule", quota)
                    if reason != "new_site":
                        with self.assertRaisesRegex(SyncError, "无法沿用原上游站点身份"):
                            service.save_config({**change, "upstream_site_mode": "same_site"})
                        self.assertEqual(service.config().state_file, original)
                    config = service.save_config({**change, "upstream_identity_base": "https://up.example.org"})
                    self.assertEqual(config["upstream_identity_base"], "")
                    if reason == "target":
                        self.assertEqual(config["target_base"], "https://UP.example.org:443")
                    self.assertNotEqual(service.config().state_file, original)
                    self.assertFalse(service.config().state_file.exists())
                    self.assertTrue(original.exists())
                    self.assertEqual(service.store.get("report"), {})
                    self.assertEqual(service.store.get("groups"), [])
                    self.assertEqual(service.store.get("low_cost:openai"), {})
                    self.assertEqual(service.store.get("low_cost:openai_schedule"), {})
                    self.assertEqual(service.store.get("users"), [] if reason == "target" else [{"id": 2}])
                    self.assertEqual(service.store.get("connection_target"), None if reason == "target" else {"ok": True})
                    self.assertEqual(service.store.get("quota_rule")["enabled"], reason != "target")
                    self.assertEqual(service.store.get("quota_retry"), None if reason == "target" else {"retry_at": 99})
                finally:
                    service.close()

    def test_state_and_web_cache_preserve_identity_when_only_preferred_routes_exist(self):
        for source in ("group_cache", "preferred_cache", "legacy_preferred_state"):
            with self.subTest(source=source):
                service = Service(self.root / source, start_scheduler=False)
                try:
                    old_base = "https://up.example.org"
                    service.save_config({"upstream_base": old_base, "stable_groups": [new_rule("low_cost", "openai")]})
                    old_profile = service.config().state_file
                    if source == "group_cache":
                        service.store.put("groups", [{"id": 5}])
                    elif source == "preferred_cache":
                        service.store.put("low_cost:openai", {"local_group_id": 7})
                    else:
                        state = State(service.config())
                        state.data["low_cost"] = {"upstream_id": 3}
                        state.save()
                        self.assertEqual(service._state_route_counts(old_profile), (0, 0))
                        self.assertTrue(service.upstream_identity_info()["has_routes"])
                    self.assertEqual(service.save_config({"upstream_base": "https://new.example.org"})["upstream_identity_base"], old_base)
                    self.assertEqual(service.config().state_file, old_profile)
                finally:
                    service.close()

    def test_initial_setup_and_identity_validation(self):
        service = Service(self.root, start_scheduler=False)
        self.addCleanup(service.close)
        placeholder = service.config().state_file
        state = State(service.config())
        state.data["sessions"]["upstream"] = {"email": ""}
        state.save()
        self.assertFalse(service.upstream_identity_info()["has_routes"])
        saved = service.save_config({"upstream_base": "https://setup.example.org"})
        self.assertEqual(saved["upstream_identity_base"], "")
        self.assertNotEqual(service.config().state_file, placeholder)
        for changes, message in (({"upstream_identity_base": 1}, "地址与凭据必须为文本"),
                                 ({"upstream_identity_base": "ftp://old.example.org"}, "UPSTREAM_IDENTITY_BASE_URL"),
                                 ({"upstream_identity_base": saved["target_base"]}, "上游与目标站点不能相同"),
                                 ({"upstream_site_mode": ["same_site"]}, "上游站点切换方式无效")):
            with self.subTest(changes=changes):
                with self.assertRaisesRegex(SyncError, message):
                    service.save_config(changes)
                self.assertEqual(service.public_config(), saved)
        service.busy.add("active-task")
        with self.assertRaisesRegex(SyncError, "任务执行中"):
            service.save_config({"upstream_identity_base": "https://original.example.org"})
        self.assertEqual(service.public_config(), saved)
        service.busy.clear()
        self.assertEqual(service.save_config({"upstream_identity_base": " https://setup.example.org/api/v1/ "}), saved)

    def test_config_rejects_equivalent_target_endpoints_without_rewriting_valid_spelling(self):
        for scheme, port in (("http", 80), ("https", 443)):
            with self.subTest(scheme=scheme):
                target = f"{scheme}://target.example"
                equivalent = f"{scheme}://TARGET.example:{port}/api/v1/"
                with self.assertRaisesRegex(SyncError, "上游与目标站点不能相同"):
                    Config(equivalent, target)
                with self.assertRaisesRegex(SyncError, "上游与目标站点不能相同"):
                    Config(f"{scheme}://other.example", target, upstream_identity_base=equivalent)
                different_site_path = f"{scheme}://TARGET.example:{port}/another-site"
                config = Config(different_site_path, target)
                self.assertEqual(config.upstream_base, different_site_path)
                self.assertEqual(config.upstream_identity_api, different_site_path + "/api/v1")

    def test_recovery_lists_only_matching_profiles_and_schedules_sync(self):
        service = Service(self.root, start_scheduler=False)
        self.addCleanup(service.close)
        service.save_config({"upstream_base": "https://current.example.org", "upstream_email": "up@example.org",
                             "target_base": "https://local.example.org", "sync_enabled": True})
        current_config = service.config()
        State(current_config).save()
        group_routes = {"1": {"local_group_id": 4}, "2": {"upstream_key_id": 30}, "3": "invalid"}

        def write_profile(host, mtime, *, routes=None, settings=None, **overrides):
            config = Config.from_web({**service.store.get("config"), "upstream_base": host, **(settings or {})}, self.root)
            state = State(config)
            state.data.update(groups=routes or {}, **overrides)
            state.save()
            os.utime(config.state_file, (mtime, mtime))
            return config

        older = write_profile("https://old.example.org", 1730000001, routes=group_routes)
        recent = write_profile("https://recent.example.org", 1730000002, routes=group_routes,
                               low_cost={"local_account_id": 10}, **{"best_source:openai": {"local_group_id": 20}})
        write_profile("https://key-only.example.org", 1730000003, routes={"2": {"upstream_key_id": 30}})
        write_profile("https://other-user.example.org", 1730000004, routes=group_routes,
                      settings={"upstream_email": "other@example.org"})
        write_profile("https://other-target.example.org", 1730000005, routes=group_routes,
                      settings={"target_base": "https://different-local.example.org"})
        write_profile("https://wrong-version.example.org", 1730000006, routes=group_routes, version=9)
        write_profile("https://invalid-address.example.org", 1730000007, routes=group_routes,
                      identity={"upstream_api": "https://[broken", "upstream_email": current_config.upstream_email,
                                "target_api": current_config.target_api})
        for host in ("CURRENT", "LOCAL"):
            write_profile(f"https://duplicate-{host}.example.org", 1730000008, routes=group_routes,
                          identity={"upstream_api": f"https://{host}.example.org:443/api/v1",
                                    "upstream_email": current_config.upstream_email,
                                    "target_api": current_config.target_api})
        broken = self.root / "profiles" / "broken" / "state.json"
        broken.parent.mkdir()
        broken.write_text("invalid JSON", encoding="utf-8")
        self.assertEqual(service._state_route_counts(broken), (0, 0))
        identity = service.overview()["upstream_identity"]
        self.assertFalse(identity["has_routes"])
        self.assertFalse(identity["migrated"])
        self.assertEqual(identity["current"], current_config.upstream_base)
        candidates = identity["candidates"]
        self.assertEqual([item["identity_base"] for item in candidates], [recent.upstream_base, older.upstream_base])
        self.assertEqual([(item["groups"], item["stable_groups"]) for item in candidates], [(1, 2), (1, 0)])
        self.assertGreater(candidates[0]["updated_at"], candidates[1]["updated_at"])

        service.store.put("report", {"errors": ["GROUP_EXISTS"]})
        service.store.put("connection_upstream", {"ok": True})
        with patch("relaydesk.service.time.time", return_value=1730000009):
            service.save_config({"upstream_identity_base": candidates[0]["identity_base"]})
        self.assertEqual(service.config().state_file, recent.state_file)
        self.assertEqual(service.store.get("sync_schedule"), {"next_run": 1730000009})
        self.assertEqual(service.store.get("report"), {})
        self.assertEqual(service.store.get("connection_upstream"), {"ok": True})
        recovered = service.overview()["upstream_identity"]
        self.assertTrue(recovered["has_routes"])
        self.assertTrue(recovered["migrated"])
        self.assertEqual(recovered["source_id"], candidates[0]["source_id"])
        self.assertEqual([item["identity_base"] for item in recovered["candidates"]],
                         ["https://CURRENT.example.org:443", older.upstream_base])

    def test_saved_file_encrypts_credentials_and_survives_restart(self):
        service = Service(self.root, start_scheduler=False)
        service.save_config({"upstream_password": "private-password", "target_admin_api_key": "adm_sc_private_key",
                             "prefix": "saved-", "sync_platform_limits": {"openai": 0, "kimi": 4},
                             "stable_groups": [new_rule("low_cost", "kimi", score_minutes=20, retry_minutes=3)]})
        raw = (self.root / "config.json").read_text(encoding="utf-8")
        self.assertNotIn("private-password", raw)
        self.assertNotIn("adm_sc_private_key", raw)
        self.assertEqual(json.loads(raw)["config"]["prefix"], "saved-")
        self.assertIn("encrypted", json.loads(raw)["config"]["upstream_password"])
        service.close()
        restarted = Service(self.root, start_scheduler=False)
        try:
            self.assertEqual(restarted.store.get("config")["upstream_password"], "private-password")
            self.assertEqual(restarted.public_config()["sync_platform_limits"], {"openai": 0, "kimi": 4})
            self.assertEqual(restarted.public_config()["stable_groups"],
                             [new_rule("low_cost", "kimi", score_minutes=20, retry_minutes=3)])
            with restarted.store.connect() as connection:
                self.assertEqual(connection.execute("SELECT COUNT(*) FROM settings WHERE key IN ('config','quota_rule')").fetchone()[0], 0)
            if os.name != "nt":
                self.assertEqual((self.root / "config.json").stat().st_mode & 0o777, 0o600)
        finally:
            restarted.close()

    def test_provider_count_default_migrates_and_custom_threshold_survives_restart(self):
        values = default_settings()
        self.assertEqual(values["providers_min_groups"], 10)
        del values["providers_min_groups"]  # a configuration saved before the guard existed
        Store(self.root).put("config", values)
        self.assertEqual(Config.from_web(values, self.root).providers_min_groups, 10)
        service = Service(self.root, start_scheduler=False)
        try:
            self.assertEqual(service.public_config()["providers_min_groups"], 10)
            self.assertEqual(service.config().providers_min_groups, 10)
            saved = json.loads((self.root / "config.json").read_text(encoding="utf-8"))
            self.assertEqual(saved["config"]["providers_min_groups"], 10)
            service.save_config({"providers_min_groups": 2})
        finally:
            service.close()
        restarted = Service(self.root, start_scheduler=False)
        try:
            self.assertEqual(restarted.config().providers_min_groups, 2)
        finally:
            restarted.close()

    def test_sqlite_configuration_migrates_once_and_file_wins_on_restart(self):
        store = Store(self.root)
        original = default_settings()
        original.update(upstream_password="legacy-secret", prefix="legacy-")
        rule = {"enabled": False, "scope": "selected", "user_ids": [3], "timezone": "Asia/Shanghai", "amount": 30}
        mapping = self.root / "profiles/saved/state.json"
        mapping.parent.mkdir(parents=True)
        mapping.write_text('{"groups":{"7":{"upstream_key_id":123}}}', encoding="utf-8")
        before = mapping.read_bytes()
        with store.connect() as connection:
            for key, value in {"config": original, "quota_rule": rule}.items():
                connection.execute("INSERT INTO settings VALUES (?,?)", (key, store.encrypt(value)))
        migrated = Store(self.root)
        self.assertEqual(migrated.get("config"), original)
        self.assertEqual(migrated.get("quota_rule"), rule)
        self.assertNotIn("legacy-secret", (self.root / "config.json").read_text(encoding="utf-8"))
        updated = {**original, "prefix": "file-wins-"}
        migrated.put("config", updated)
        with migrated.connect() as connection:
            connection.execute("INSERT INTO settings VALUES ('config',?)", (migrated.encrypt(original),))
        self.assertEqual(Store(self.root).get("config")["prefix"], "file-wins-")
        self.assertEqual(mapping.read_bytes(), before)

    def test_legacy_concurrency_setting_migrates_once(self):
        # 3 was the old untouched default and moves to 100; a changed value is kept.
        for legacy, expected in ((3, 100), (10, 10)):
            with self.subTest(legacy=legacy):
                root = self.root / str(legacy)
                values = default_settings()
                del values["account_concurrency"]
                Store(root).put("config", {**values, "concurrency": legacy})
                self.assertEqual(Config.from_web({**values, "concurrency": legacy}, root).concurrency, expected)
                service = Service(root, start_scheduler=False)
                try:
                    self.assertEqual(service.public_config()["account_concurrency"], expected)
                    self.assertNotIn("concurrency", service.store.get("config"))
                    self.assertEqual(service.config().concurrency, expected)
                    service.save_config({"account_concurrency": 3})
                finally:
                    service.close()
                restarted = Service(root, start_scheduler=False)
                try:
                    self.assertEqual(restarted.public_config()["account_concurrency"], 3)
                finally:
                    restarted.close()
        self.assertEqual(default_settings()["account_concurrency"], 100)

    def test_failed_save_preserves_previous_file(self):
        store = Store(self.root)
        store.put("config", default_settings())
        before = (self.root / "config.json").read_bytes()
        with patch("relaydesk.configuration.write_private_json", side_effect=OSError("disk full")):
            with self.assertRaises(SyncError):
                store.put("config", {**default_settings(), "prefix": "failed-"})
        self.assertEqual((self.root / "config.json").read_bytes(), before)

    def test_atomic_save_retries_transient_permission_error(self):
        path = self.root / "state.json"
        write_private_json(path, {"version": 1})
        original = os.replace
        attempts = []

        def briefly_busy(source, target):
            attempts.append(target)
            if len(attempts) < 3:
                self.assertEqual(json.loads(path.read_text()), {"version": 1})
                raise PermissionError("File temporarily busy")
            original(source, target)

        with patch("sync_sub2api.os.replace", side_effect=briefly_busy), patch("sync_sub2api.time.sleep") as sleep:
            write_private_json(path, {"version": 2})
        self.assertEqual(json.loads(path.read_text()), {"version": 2})
        self.assertEqual([call.args[0] for call in sleep.call_args_list], [.05, .1])
        self.assertEqual(list(self.root.iterdir()), [path])

    def test_persistent_permission_error_is_bounded_and_preserves_old_state(self):
        path = self.root / "state.json"
        write_private_json(path, {"version": 1})
        with patch("sync_sub2api.os.replace", side_effect=PermissionError("Read only")) as replace:
            with patch("sync_sub2api.time.sleep") as sleep:
                with self.assertRaises(PermissionError):
                    write_private_json(path, {"version": 2})
        self.assertEqual(replace.call_count, 5)
        self.assertEqual(sleep.call_count, 4)
        self.assertEqual(json.loads(path.read_text()), {"version": 1})
        self.assertEqual(list(self.root.iterdir()), [path])

    def test_invalid_file_is_not_overwritten_by_migration_or_defaults(self):
        store = Store(self.root)
        for text in ("{broken", '{"version":true}', '{"version":1,"config":[]}', '{"version":9}'):
            (self.root / "config.json").write_text(text, encoding="utf-8")
            with self.assertRaises(SyncError):
                Store(self.root)
            self.assertEqual((self.root / "config.json").read_text(encoding="utf-8"), text)

    def test_multiple_store_instances_preserve_both_sections_during_concurrent_saves(self):
        first, second = Store(self.root), Store(self.root)
        errors = []

        def update(store, key):
            try:
                for index in range(10):
                    store.put(key, {"counter": index})
            except Exception as error:
                errors.append(type(error).__name__)

        threads = [threading.Thread(target=update, args=(first, "config")),
                   threading.Thread(target=update, args=(second, "quota_rule"))]
        for thread in threads: thread.start()
        for thread in threads: thread.join()
        self.assertEqual(errors, [])
        self.assertEqual(first.get("config"), {"counter": 9})
        self.assertEqual(first.get("quota_rule"), {"counter": 9})

    def test_same_site_target_url_switch_keeps_profile_target_id_users_and_quota_rule(self):
        service = Service(self.root, start_scheduler=False)
        self.addCleanup(service.close)
        service.save_config({
            "upstream_base": "https://up.example.org", "upstream_email": "up@example.org",
            "target_base": "https://sa.example.org", "sync_enabled": True,
            "stable_groups": [new_rule("low_cost", "openai")],
        })
        original_path = service.config().state_file
        original_target_id = service.target_identity_info()["target_id"]
        state = State(service.config())
        state.data["groups"]["7"] = {"local_group_id": 11, "upstream_key_id": 42}
        state.save()
        service.store.put("groups", [{"upstream_id": 7, "local_group_id": 11, "key_id": 42}])
        service.store.put("users", [{"id": 2, "email": "alice@example.org"}])
        service.store.put("connection_target", {"ok": True})
        service.store.put("quota_retry", {"period": "2026-12", "target_base": "https://sa.example.org", "retry_at": 99})
        service.save_quota_rule({"enabled": True, "scope": "selected", "user_ids": [2], "amount": 50})
        service.store.put("quota_retry", {"period": "2026-12", "target_base": "https://sa.example.org", "retry_at": 99})

        # Switching to a LAN IP on the same local Sub2API preserves profile, target_id, users, and quota rule.
        saved = service.save_config({"target_base": "http://172.16.1.225:8080"})
        self.assertEqual(saved["target_base"], "http://172.16.1.225:8080")
        self.assertEqual(saved["target_identity_base"], "https://sa.example.org")
        self.assertEqual(service.config().state_file, original_path)
        self.assertEqual(service.target_identity_info()["target_id"], original_target_id)
        self.assertIsNone(service.store.get("connection_target"))
        self.assertEqual(service.store.get("users"), [{"id": 2, "email": "alice@example.org"}])
        self.assertTrue(service.store.get("quota_rule")["enabled"])
        self.assertEqual(service.store.get("quota_rule")["user_ids"], [2])
        self.assertEqual(service.store.get("quota_retry")["target_base"], "https://sa.example.org")

        # F1: explicit target_site_mode="new_site" must reject reopening the old target identity A,
        # and F9: clearing target_identity_base while same_site is selected must be rejected.
        with self.assertRaisesRegex(SyncError, "不能与当前沿用的原本地站点身份相同"):
            service.save_config({"target_base": "https://sa.example.org", "target_site_mode": "new_site"})
        with self.assertRaisesRegex(SyncError, "同时清空了原本地站点地址"):
            service.save_config({"target_base": "http://172.16.1.226:8080", "target_site_mode": "same_site",
                                 "target_identity_base": ""})
        # F8: loopback aliases (127.0.0.1 vs localhost vs [::1]) are rejected as self-sync.
        with self.assertRaisesRegex(SyncError, "上游与目标站点不能相同"):
            service.save_config({"upstream_base": "http://127.0.0.1:8080", "target_base": "http://localhost:8080",
                                 "upstream_site_mode": "new_site", "target_site_mode": "new_site"})
        # F10: combined save moving upstream_identity_base to old target identity while target switches to new_site succeeds.
        combined = service.save_config({
            "upstream_identity_base": "https://sa.example.org",
            "target_base": "https://fresh-target.example.org",
            "target_site_mode": "new_site",
        })
        self.assertEqual(combined["upstream_identity_base"], "https://sa.example.org")
        self.assertEqual(combined["target_identity_base"], "")
        self.assertFalse(service.store.get("quota_rule")["enabled"])

        # Restore back to test reverting target_base to original identity cleanly.
        service.save_config({
            "upstream_base": "https://up.example.org", "upstream_site_mode": "new_site",
            "target_base": "http://172.16.1.225:8080", "target_identity_base": "https://sa.example.org",
        })
        # Switching back to the original domain collapses target_identity_base cleanly.
        reverted = service.save_config({"target_base": "https://sa.example.org"})
        self.assertEqual(reverted["target_identity_base"], "")
        self.assertEqual(service.config().state_file, original_path)

        # F1: switching to a target with new_site clears any cached target session on that profile.
        cached = State(service.config())
        cached.data["sessions"]["target"] = {"access_token": "stale-jwt"}
        cached.save()
        old_epoch = service.overview()["target_epoch"]
        service.save_config({"target_base": "https://sa.example.org", "target_site_mode": "new_site"})
        self.assertNotIn("target", State(service.config()).data["sessions"])
        # F5: replacing the target behind the same URL rotates target_epoch and rejects stale quota actions.
        self.assertNotEqual(service.overview()["target_epoch"], old_epoch)
        with self.assertRaisesRegex(SyncError, "本地站点已变更"):
            service.submit_quota_reset(
                {"enabled": False, "scope": "selected", "user_ids": [2], "amount": 50},
                expected_target_base="https://sa.example.org",
                expected_target_epoch=old_epoch,
            )
        with self.assertRaisesRegex(SyncError, "本地站点已变更"):
            service.save_quota_rule(
                {"enabled": True, "scope": "selected", "user_ids": [2], "amount": 50},
                expected_target_epoch=old_epoch,
            )

        # target_key_prefix: validates 12-hex format, clears on new_site or explicit target_identity_base change,
        # and filters adopted prefix out of target_identity_info()["foreign_key_prefixes"].
        with self.assertRaisesRegex(SyncError, "12 位小写十六进制"):
            service.save_config({"target_key_prefix": "not-a-prefix"})
        service.store.put("report", {"foreign_key_prefixes": [{"target_id": "9203fa4e5a4a", "keys": 200, "matched_groups": 30}]})
        self.assertEqual(len(service.target_identity_info()["foreign_key_prefixes"]), 1)
        adopted_prefix = service.save_config({"target_key_prefix": "9203FA4E5A4A"})
        self.assertEqual(adopted_prefix["target_key_prefix"], "9203fa4e5a4a")
        self.assertEqual(service.target_identity_info()["target_id"], "9203fa4e5a4a")
        self.assertEqual(service.target_identity_info()["foreign_key_prefixes"], [])
        cleared_by_url = service.save_config({"target_identity_base": "https://other-id.example.org"})
        self.assertEqual(cleared_by_url["target_key_prefix"], "")
        service.save_config({"target_key_prefix": "abcdef012345"})
        cleared_by_new_site = service.save_config({"target_base": "https://brand-new.example.org", "target_site_mode": "new_site"})
        self.assertEqual(cleared_by_new_site["target_key_prefix"], "")

    def test_target_identity_startup_auto_adoption_recovers_keys_after_lan_switch(self):
        service = Service(self.root, start_scheduler=False)
        service.save_config({
            "upstream_base": "https://aihub.example.org", "upstream_email": "u@example.org",
            "target_base": "https://sa.example.org", "sync_enabled": True,
        })
        old_profile = service.config().state_file
        old_state = State(service.config())
        old_state.data["groups"]["7"] = {"local_group_id": 11, "upstream_key_id": 101}
        old_state.data["groups"]["8"] = {"local_group_id": 12, "upstream_key_id": 102}
        old_state.save()
        # Simulate pre-upgrade switch to LAN IP creating a fresh state.json with discovered local_group_id but 0 keys.
        service.save_config({"target_base": "http://172.16.1.225:8080", "target_site_mode": "new_site"})
        new_state = State(service.config())
        new_state.data["groups"]["7"] = {"local_group_id": 11, "last_status": "active"}
        new_state.data["groups"]["8"] = {"local_group_id": 12, "last_status": "inactive"}
        new_state.save()
        rule = service.save_quota_rule({"enabled": True, "scope": "all_employees", "amount": 50})
        service.store.put("quota_retry", {
            "period": "2026-12", "rule": rule, "rule_version": service._quota_rule_version(),
            "target_base": "http://172.16.1.225:8080", "retry_at": 99,
        })
        raw = service.store.get("config")
        raw.pop("target_identity_base", None)
        service.store.put("config", raw)
        service.close()

        upgraded = Service(self.root, start_scheduler=False)
        try:
            self.assertEqual(upgraded.public_config()["target_identity_base"], "https://sa.example.org")
            self.assertEqual(upgraded.config().state_file, old_profile)
            self.assertTrue(upgraded.target_identity_info()["has_keys"])
            # F7: pending monthly retry saved under pre-adoption LAN URL is migrated to the adopted identity.
            self.assertEqual(upgraded.store.get("quota_retry")["target_base"], "https://sa.example.org")
            self.assertTrue(any("已自动沿用原本地站点身份" in row["message"] for row in upgraded.store.logs()))
        finally:
            upgraded.close()

        # F2: an empty unrelated target B with 0 matched groups must NOT auto-adopt target A on startup.
        unrelated = self.root / "unrelated"
        svc2 = Service(unrelated, start_scheduler=False)
        svc2.save_config({
            "upstream_base": "https://aihub.example.org", "upstream_email": "u@example.org",
            "target_base": "https://target-a.example.org",
        })
        s_a = State(svc2.config())
        s_a.data["groups"]["7"] = {"local_group_id": 11, "upstream_key_id": 101}
        s_a.save()
        svc2.save_config({"target_base": "https://target-b.example.org", "target_site_mode": "new_site"})
        raw2 = svc2.store.get("config")
        raw2.pop("target_identity_base", None)
        svc2.store.put("config", raw2)
        svc2.close()
        restarted2 = Service(unrelated, start_scheduler=False)
        try:
            self.assertEqual(restarted2.public_config()["target_identity_base"], "")
            self.assertEqual(len(restarted2.target_identity_info()["candidates"]), 1)
        finally:
            restarted2.close()

        # F2 (account ID conflict): independent target B sharing numeric local_group_id=11 with target A
        # but having a different local_account_id must NOT auto-adopt target A on startup.
        conflicting = self.root / "conflicting"
        svc3 = Service(conflicting, start_scheduler=False)
        svc3.save_config({
            "upstream_base": "https://aihub.example.org", "upstream_email": "u@example.org",
            "target_base": "https://target-a.example.org",
        })
        s3_a = State(svc3.config())
        s3_a.data["groups"]["7"] = {"local_group_id": 11, "local_account_id": 21, "upstream_key_id": 101}
        s3_a.save()
        svc3.save_config({"target_base": "https://target-b.example.org", "target_site_mode": "new_site"})
        s3_b = State(svc3.config())
        s3_b.data["groups"]["7"] = {"local_group_id": 11, "local_account_id": 99, "last_status": "active"}
        s3_b.save()
        raw3 = svc3.store.get("config")
        raw3.pop("target_identity_base", None)
        svc3.store.put("config", raw3)
        svc3.close()
        restarted3 = Service(conflicting, start_scheduler=False)
        try:
            self.assertEqual(restarted3.public_config()["target_identity_base"], "")
            info3 = restarted3.target_identity_info()
            self.assertEqual(info3["candidates"][0]["matched_groups"], 0)
        finally:
            restarted3.close()

    def test_cli_reads_web_file_and_does_not_load_dotenv(self):
        result = subprocess.run([sys.executable, "-X", "utf8", str(Path(__file__).resolve().parent.parent / "sync_sub2api.py"),
                                 "--data-dir", str(self.root), "--inspect-upstream"],
                                capture_output=True, text=True, encoding="utf-8")
        self.assertEqual(result.returncode, 1)
        self.assertIn("请先启动 Web", result.stderr)
        self.assertNotIn("Traceback", result.stderr)

    def test_cli_daemon_reloads_the_saved_upstream_domain_between_cycles(self):
        service = Service(self.root, start_scheduler=False)
        self.addCleanup(service.close)
        old_base, new_base = "https://old.example.org", "https://new.example.org"
        service.save_config({"upstream_base": old_base, "upstream_email": "up@example.org"})
        old_config = service.config()
        State(old_config).save()
        seen = []

        class StopAfterTwoCycles:
            stopping = False

            def is_set(self):
                return self.stopping

            def wait(self, _delay):
                if len(seen) == 1:
                    service.save_config({"upstream_base": new_base, "upstream_site_mode": "same_site"})
                else:
                    self.stopping = True

        stop = StopAfterTwoCycles()
        with (patch("sync_sub2api.threading", SimpleNamespace(Event=lambda: stop)),
              patch("sync_sub2api.signal.signal"),
              patch("sync_sub2api.logging.basicConfig"),
              patch("sync_sub2api.Synchronizer") as synchronizer):
            def cycle(**_kwargs):
                seen.append(synchronizer.call_args.args[0])
                return {"errors": []}

            synchronizer.return_value.cycle.side_effect = cycle
            report = self.root / "test-report.json"
            result = main(["--data-dir", str(self.root), "--daemon", "--apply", "--group-id", "7", "--report", str(report)])
        self.assertEqual(result, 0)
        self.assertEqual([config.upstream_base for config in seen], [old_base, new_base])
        for config in seen:
            self.assertEqual(config.state_file, old_config.state_file)
            self.assertEqual(config.effective_upstream_identity_base, old_base)
            self.assertEqual(config.group_ids, {7})
            self.assertEqual(config.report_file, report)
            self.assertFalse(config.dry_run)


if __name__ == "__main__":
    unittest.main()
