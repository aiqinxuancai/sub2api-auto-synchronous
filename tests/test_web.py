"""Local HTTP integration tests for employee management and the Web console."""

import copy
import json
import shutil
import tempfile
import threading
import time
import unittest
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import call, patch
from urllib.parse import urlsplit, parse_qs
from zoneinfo import ZoneInfo

from fastapi.testclient import TestClient

from relaydesk.service import Service, next_month
from relaydesk.low_cost import LowCostSelector
from relaydesk.rules import new_rule
from relaydesk.scoring import DEFAULT_WEIGHTS
from relaydesk.web import create_app
from sync_sub2api import State, SyncError, Synchronizer, progress, progress_request
from test_sync import DECLARED, FakeSites


class WebSites(FakeSites):
    def __init__(self):
        super().__init__()
        self.users = [
            {"id": 1, "email": "admin@example.com", "username": "管理员", "role": "admin",
             "balance": 500, "concurrency": 10, "status": "active", "allowed_groups": []},
            {"id": 2, "email": "alice@example.com", "username": "Alice", "role": "user",
             "balance": 7.5, "concurrency": 5, "status": "active", "allowed_groups": []},
            {"id": 3, "email": "bob@example.com", "username": "Bob", "role": "user",
             "balance": 23, "concurrency": 5, "status": "active", "allowed_groups": []},
        ]
        self.user_mutations = []
        self.fail_users = set()
        self.uncertain_users = set()
        # Model distribution per member, as /admin/dashboard/models reports it.
        self.usage = {
            2: [{"model": "claude-sonnet-4-5", "requests": 30, "input_tokens": 9000, "output_tokens": 3000,
                 "cache_creation_tokens": 0, "cache_read_tokens": 6000, "total_tokens": 18000,
                 "cost": 80.0, "actual_cost": 72.5, "account_cost": 40.0},
                {"model": "gpt-5", "requests": 10, "input_tokens": 1000, "output_tokens": 1000,
                 "cache_creation_tokens": 0, "cache_read_tokens": 0, "total_tokens": 2000,
                 "cost": 25.0, "actual_cost": 20.0, "account_cost": 9.0}],
        }
        self.usage_queries = []
        self.usage_status = 200
        self.timeline = []

    def handle(self, method, raw_path, headers, body):
        parsed = urlsplit(raw_path)
        path, query = self.canonical_path(parsed.path), parse_qs(parsed.query)
        if path == "/up/api/v1/auth/login" and body.get("password") != "test-password":
            return 401, None
        if path == "/down/api/v1/admin/dashboard/models":
            if headers.get("x-api-key") != "test-admin-key":
                return 401, None
            self.usage_queries.append({key: values[0] for key, values in query.items()})
            self.timeline.append(("usage", int(query["user_id"][0])))
            if self.usage_status != 200:
                return self.usage_status, None
            return 200, {"models": copy.deepcopy(self.usage.get(int(query["user_id"][0]), [])),
                         "start_date": query["start_date"][0], "end_date": query["end_date"][0]}
        if path.startswith("/down/api/v1/admin/users"):
            if headers.get("x-api-key") != "test-admin-key":
                return 401, None
            if method == "GET":
                page, size = int(query.get("page", [1])[0]), int(query.get("page_size", [100])[0])
                return 200, {"items": copy.deepcopy(self.users[(page - 1) * size:page * size]), "total": len(self.users)}
            self.user_mutations.append((method, path, copy.deepcopy(body), headers.get("Idempotency-Key")))
            if "/users/" in path:
                self.timeline.append(("reset", int(path.split("/users/")[1].split("/")[0])))
            if path == "/down/api/v1/admin/users" and method == "POST":
                if any(user["email"] == body["email"] for user in self.users):
                    return 409, None
                row = {**body, "id": max(user["id"] for user in self.users) + 1, "status": "active"}
                row.pop("password", None)
                self.users.append(row)
                return 200, copy.deepcopy(row)
            user_id = int(path.split("/users/")[1].split("/")[0])
            if user_id in self.fail_users:
                return 403, None
            user = next(user for user in self.users if user["id"] == user_id)
            if method == "POST" and body.get("operation") != "set":
                return 400, None
            user["balance"] = body["balance"]
            return (503, None) if user_id in self.uncertain_users else (200, copy.deepcopy(user))
        return super().handle(method, raw_path, headers, body)


class LocalSites:
    def __init__(self):
        self.fake = WebSites()
        fake = self.fake

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self): self.respond()
            def do_POST(self): self.respond()
            def do_PUT(self): self.respond()

            def respond(self):
                length = int(self.headers.get("Content-Length", 0))
                body = json.loads(self.rfile.read(length)) if length else None
                status, data = fake.handle(self.command, self.path, self.headers, body)
                envelope = {"code": 0 if status == 200 else status, "message": "result", "data": data}
                if reason := fake.error_reason(status, self.path):
                    envelope["reason"] = reason
                raw = json.dumps(envelope).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def log_message(self, *args): pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
        self.thread.start()
        self.base = f"http://127.0.0.1:{self.server.server_port}"

    def configure(self, service):
        service.save_config({
            "upstream_base": self.base + "/up", "upstream_email": "test@example.com",
            "upstream_password": "test-password", "target_base": self.base + "/down",
            "target_admin_api_key": "test-admin-key", "request_interval": 0,
            "max_new_keys": 2, "sync_enabled": False, "providers_min_groups": 0})  # tiny isolated fixtures

    def close(self):
        self.server.shutdown(); self.server.server_close(); self.thread.join()


def await_job(service, job_id, timeout=12):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        job = service.store.job(job_id)
        if job and job["status"] not in {"queued", "running"}:
            return job
        time.sleep(0.02)
    raise AssertionError("Job did not finish")


class WebTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.sites = LocalSites()
        self.service = Service(self.root / "data", start_scheduler=False)
        self.sites.configure(self.service)
        self.client = TestClient(create_app(service=self.service))
        self.client.__enter__()
        response = self.client.post("/api/auth/setup", json={"password": "test-console-password"})
        self.assertEqual(response.status_code, 200)
        self.headers = {"X-CSRF-Token": response.json()["csrf"]}

    def tearDown(self):
        self.client.__exit__(None, None, None)
        self.service.close()
        self.sites.close()
        self.temp.cleanup()

    def post(self, path, body=None):
        return self.client.post("/api" + path, json=body or {}, headers=self.headers)

    def job(self, path, body=None):
        response = self.post(path, body)
        self.assertEqual(response.status_code, 200, response.text)
        return await_job(self.service, response.json()["job_id"])

    def test_job_history_pages_back_beyond_the_polled_page(self):
        store = self.service.store
        ids = []
        for index in range(5):
            job_id, _ = store.create_job("connect", {"index": index})
            with store.connect() as connection:
                connection.execute("UPDATE jobs SET status='success', created=? WHERE id=?", (1000 + index, job_id))
            ids.append(job_id)
        page = lambda query: [item["id"] for item in self.client.get("/api/jobs?" + query).json()["items"]]
        self.assertEqual(page("before=1005&limit=2"), [ids[4], ids[3]])
        self.assertEqual(page("before=1003&limit=2"), [ids[2], ids[1]])
        self.assertEqual(page("before=1001&limit=2"), [ids[0]])
        self.assertEqual(len(page("limit=100000")), len(page("limit=200")))
        self.assertEqual(self.client.get(f"/api/jobs/{ids[0]}").json()["id"], ids[0])
        self.assertEqual(self.client.get("/api/jobs/missing").status_code, 404)

    def test_running_job_shows_its_step_and_pending_request(self):
        store = self.service.store
        job_id, _ = store.create_job("sync", {})
        store.set_job(job_id, "running")
        self.service.context.job_id = job_id  # as on the worker thread
        try:
            progress("同步分组 「Alpha」#7", 2, 5)
            progress_request("target", "PUT", "/admin/groups/3?page=1")
        finally:
            self.service.context.job_id = None
        shown = self.client.get(f"/api/jobs/{job_id}").json()["progress"]
        self.assertEqual({key: shown[key] for key in ("step", "done", "total", "request")},
                         {"step": "同步分组 「Alpha」#7", "done": 2, "total": 5, "request": "本地 PUT /admin/groups/3"})
        listed = next(item for item in self.client.get("/api/jobs").json()["items"] if item["id"] == job_id)
        self.assertEqual(listed["progress"]["step"], shown["step"])
        self.assertEqual(store.logs(job_id=job_id), [])  # progress is not written to the log
        store.set_job(job_id, "success")
        self.assertNotIn("progress", self.client.get(f"/api/jobs/{job_id}").json())

    def test_job_logs_list_only_that_jobs_lines(self):
        other = self.job("/jobs/refresh-users")
        sync = self.job("/jobs/sync")
        lines = self.client.get(f"/api/jobs/{sync['id']}/logs").json()["items"]
        self.assertEqual(lines[0]["message"], "开始同步可用分组")
        self.assertIn(lines[-1]["message"], {"任务完成", "任务部分完成，请查看明细"})
        self.assertEqual({line["job_id"] for line in lines}, {sync["id"]})
        newer = self.client.get(f"/api/jobs/{sync['id']}/logs?after={lines[-2]['id']}").json()["items"]
        self.assertEqual(newer, lines[-1:])
        self.assertTrue(self.client.get(f"/api/jobs/{other['id']}/logs").json()["items"])
        self.assertEqual(self.client.get("/api/jobs/missing/logs").status_code, 404)

    def test_authentication_csrf_origin_and_logout(self):
        with TestClient(create_app(service=self.service)) as other:
            self.assertEqual(other.get("/api/config").status_code, 401)
            self.assertEqual(other.get("/api/logs").status_code, 401)
            self.assertEqual(other.get("/").status_code, 200)
        self.assertEqual(self.client.put("/api/config", json={}).status_code, 403)
        response = self.client.put("/api/config", json={}, headers={**self.headers, "Origin": "https://evil.example"})
        self.assertEqual(response.status_code, 403)
        self.assertEqual(self.client.post("/api/auth/setup", json={"password": "another-password"}).status_code, 409)
        self.assertEqual(self.post("/auth/logout").status_code, 200)
        self.assertEqual(self.client.get("/api/overview").status_code, 401)
        response = self.client.post("/api/auth/login", json={"password": "test-console-password"})
        self.assertEqual(response.status_code, 200)
        self.assertIn("HttpOnly", response.headers["set-cookie"])
        self.assertIn("SameSite=strict", response.headers["set-cookie"])

    def test_secrets_are_encrypted_and_redacted_from_api_and_logs(self):
        public = self.client.get("/api/overview")
        self.assertNotIn("test-admin-key", public.text)
        self.assertNotIn("upstream_password", {key for key in public.json()["config"] if key != "secrets_set"})
        self.assertTrue(public.json()["config"]["secrets_set"]["upstream_password"])
        self.service.log("ERROR", "test-password test-admin-key sk-sensitive-created-key")
        logs = self.client.get("/api/logs").text
        self.assertNotIn("test-password", logs)
        self.assertNotIn("test-admin-key", logs)
        self.assertNotIn("sk-sensitive-created-key", logs)
        for name in ("flow.sqlite3", "flow.sqlite3-wal"):
            path = self.service.directory / name
            if path.exists():
                self.assertNotIn(b"test-password", path.read_bytes())
                self.assertNotIn(b"test-console-password", path.read_bytes())

    def test_connection_uses_supplied_password_and_does_not_replace_saved_config(self):
        first = self.job("/jobs/connect", {"side": "upstream"})
        self.assertEqual(first["status"], "success")
        bad = self.job("/jobs/connect", {"side": "upstream", "settings": {"upstream_password": "wrong-password"}})
        self.assertEqual(bad["status"], "failed")
        self.assertEqual(self.service.store.get("config")["upstream_password"], "test-password")
        good = self.job("/jobs/connect", {"side": "target"})
        self.assertEqual(good["status"], "success")

    def test_sync_and_preview_show_real_model_and_rate_and_reuse_keys(self):
        preview = self.job("/jobs/sync", {"preview": True})
        self.assertEqual(preview["status"], "success")
        self.assertFalse(self.sites.fake.mutations())
        synced = self.job("/jobs/sync")
        self.assertEqual(synced["status"], "success")
        groups = self.client.get("/api/groups").json()["items"]
        active = next(group for group in groups if group["status"] == "active")
        self.assertEqual(active["models"], DECLARED)
        self.assertEqual(active["local_rate"], 0.25)
        self.assertIn("[sub2api-sync:", active["marker"])
        self.assertEqual(len([group for group in groups if group["status"] == "excluded"]), 2)
        self.job("/jobs/sync")
        self.assertEqual(len(self.sites.fake.keys), 1)

    def test_same_site_domain_hops_keep_all_routes_bindings_and_rotated_session(self):
        self.rules(new_rule("low_cost", "openai", enabled=True), new_rule("best_source", "openai", enabled=True))
        first = self.job("/jobs/sync")
        self.assertEqual(first["status"], "success", first)
        fake = self.sites.fake
        self.assertEqual((len(fake.local_groups), len(fake.accounts), len(fake.keys)), (4, 3, 1))
        fake.users[1]["allowed_groups"] = [group["id"] for group in fake.local_groups]
        bindings = copy.deepcopy(fake.users[1]["allowed_groups"])
        original = self.service.config()
        first_identity = self.client.get("/api/overview").json()["upstream_identity"]
        initial_state = State(original)
        session = initial_state.data["sessions"]["upstream"]
        session.pop("identity_api")  # A session persisted by the version before domain migration.
        session["access_token"] = "expired"
        initial_state.save()
        initial_groups, initial_accounts, initial_keys = copy.deepcopy((fake.local_groups, fake.accounts, fake.keys))
        for path, mode in (("/up-v2", "same_site"), ("/up-v3", None), ("/up", "same_site")):
            with self.subTest(path=path):
                base = self.sites.base + path
                patch_values = {"upstream_base": base}
                if mode is not None:
                    patch_values["upstream_site_mode"] = mode
                before = self.client.get("/api/overview").json()
                before_groups = self.client.get("/api/groups").json()
                response = self.client.put("/api/config", json=patch_values, headers=self.headers)
                self.assertEqual(response.status_code, 200, response.text)
                after = self.client.get("/api/overview").json()
                self.assertEqual(after["report"], before["report"])
                self.assertEqual([entry["status"] for entry in after["stable_groups"]],
                                 [entry["status"] for entry in before["stable_groups"]])
                self.assertEqual(self.client.get("/api/groups").json(), before_groups)
                self.assertEqual(after["upstream_identity"], {**first_identity, "migrated": path != "/up"})
                config = self.service.config()
                self.assertEqual(config.state_file, original.state_file)
                self.assertEqual(config.upstream_identity_base, "" if path == "/up" else original.upstream_base)
                fake.requests.clear()

                synced = self.job("/jobs/sync")

                self.assertEqual(synced["status"], "success", synced)
                self.assertEqual(synced["result"]["endpoints_updated"], 3)
                self.assertEqual(fake.local_groups, initial_groups)
                self.assertEqual(fake.accounts, [{**account, "credentials": {**account["credentials"], "base_url": base}}
                                                 for account in initial_accounts])
                self.assertEqual(fake.keys, initial_keys)
                self.assertEqual(fake.users[1]["allowed_groups"], bindings)
                self.assertEqual(fake.user_mutations, [])
                self.assertTrue(any(request_path == path + "/api/v2/public/providers" for _, request_path, _ in fake.requests))
                self.assertFalse(any(method == "POST" and request_path.endswith(("/keys", "/groups", "/accounts"))
                                     for method, request_path, _ in fake.mutations()))
                session = State(config).data["sessions"]["upstream"]
                self.assertEqual(session["api_url"], self.sites.base + "/up-v2/api/v1")
                self.assertEqual(session["identity_api"], original.upstream_api)
                self.assertEqual(session["refresh_token"], "rotated-refresh")
                self.assertEqual((fake.logins, fake.refreshes), (1, 1))

    def test_replacing_imported_session_tokens_clears_only_that_cached_session(self):
        self.assertEqual(self.job("/jobs/sync")["status"], "success")
        original = self.service.config()
        values = self.service.store.get("config")
        values.update(upstream_auth_mode="session", upstream_access_token="original-import-access",
                      upstream_refresh_token="original-import-refresh")
        self.service.store.put("config", values)
        state = State(original)
        state.data["sessions"]["upstream"].pop("config_token_digest", None)  # Legacy session.
        target_session = {"api_url": original.target_api, "email": "", "access_token": "old-target-access"}
        state.data["sessions"]["target"] = target_session
        state.save()
        fake = self.sites.fake
        account_ids = [account["id"] for account in fake.accounts]
        updated = self.client.put("/api/config", headers=self.headers, json={
            "upstream_base": self.sites.base + "/up-v2", "upstream_site_mode": "same_site",
            "upstream_access_token": "replacement-access", "upstream_refresh_token": "replacement-refresh",
        })
        self.assertEqual(updated.status_code, 200, updated.text)
        config = self.service.config()
        self.assertEqual(config.state_file, original.state_file)
        self.assertEqual(State(config).data["sessions"], {"target": target_session})
        auth_requests = []
        handle = fake.handle

        def replacement_session(method, path, headers, body):
            if path.startswith("/up-v2/"):
                if path.endswith("/auth/refresh"):
                    auth_requests.append(body["refresh_token"])
                    if body["refresh_token"] == "replacement-refresh":
                        return 200, {"access_token": "up-token", "refresh_token": "replacement-rotated"}
                    return 401, None
                auth_requests.append(headers.get("Authorization"))
            return handle(method, path, headers, body)

        with patch.object(fake, "handle", side_effect=replacement_session):
            synced = self.job("/jobs/sync")
        self.assertEqual(synced["status"], "success", synced)
        self.assertEqual(auth_requests[:3], ["Bearer replacement-access", "replacement-refresh", "Bearer up-token"])
        self.assertEqual(synced["result"]["endpoints_updated"], len(account_ids))
        self.assertEqual([account["id"] for account in fake.accounts], account_ids)
        self.assertEqual(fake.logins, 1)
        renewed = State(config).data["sessions"]["upstream"]
        self.assertEqual(renewed["refresh_token"], "replacement-rotated")

        updated = self.client.put("/api/config", headers=self.headers, json={"target_refresh_token": "new-target-refresh"})
        self.assertEqual(updated.status_code, 200, updated.text)
        self.assertEqual(State(config).data["sessions"], {"upstream": renewed})

    def test_site_mode_rejects_conflicting_identity_and_same_base_new_site_clears_it(self):
        original = self.service.config()
        changed_base = self.sites.base + "/up-v2"
        initial = self.service.public_config()
        for mode, message in (("new_site", "不能同时指定原站点地址"),
                              ("same_site", "同时修改了原站点地址")):
            with self.subTest(mode=mode):
                response = self.client.put("/api/config", headers=self.headers, json={
                    "upstream_base": changed_base, "upstream_site_mode": mode,
                    "upstream_identity_base": self.sites.base + "/up-v3",
                })
                self.assertEqual(response.status_code, 400, response.text)
                self.assertIn(message, response.json()["error"])
                self.assertEqual(self.service.public_config(), initial)
        saved = self.client.put("/api/config", headers=self.headers,
                                json={"upstream_base": changed_base, "upstream_site_mode": "same_site"})
        self.assertEqual(saved.status_code, 200, saved.text)
        self.assertEqual(saved.json()["upstream_identity_base"], original.upstream_base)
        fresh = self.client.put("/api/config", headers=self.headers, json={"upstream_site_mode": "new_site"})
        self.assertEqual(fresh.status_code, 200, fresh.text)
        self.assertEqual(fresh.json()["upstream_identity_base"], "")
        self.assertEqual(fresh.json()["upstream_base"], changed_base)
        self.assertNotEqual(self.service.config().state_file, original.state_file)

    def test_equivalent_target_authority_cannot_be_used_as_upstream_identity(self):
        self.service.save_config({"upstream_base": "https://source.example", "target_base": "https://target.example"})
        response = self.client.put("/api/config", headers=self.headers,
                                   json={"upstream_identity_base": "https://TARGET.example:443"})
        self.assertEqual(response.status_code, 400, response.text)
        self.assertIn("上游与目标站点不能相同", response.json()["error"])
        config = self.service.config()
        for name, upstream in (("upstream-alias", "https://SOURCE.example:443/api/v1"),
                               ("target-alias", "https://TARGET.example:443/api/v1")):
            path = self.service.directory / "profiles" / name / "state.json"
            path.parent.mkdir(parents=True)
            path.write_text(json.dumps({
                "version": 1, "identity": {"upstream_api": upstream, "upstream_email": config.upstream_email,
                                          "target_api": config.target_api},
                "groups": {"7": {"local_group_id": 1}}, "sessions": {},
            }), encoding="utf-8")
        overview = self.client.get("/api/overview")
        self.assertEqual(overview.status_code, 200, overview.text)
        self.assertEqual(overview.json()["upstream_identity"]["candidates"], [])
        self.service.save_config({"upstream_identity_base": "https://previous.example"})
        result = self.client.put("/api/config", headers=self.headers,
                                 json={"target_base": "https://PREVIOUS.example:443"})
        self.assertEqual(result.status_code, 200, result.text)
        self.assertEqual(result.json()["upstream_identity_base"], "")

    def test_malformed_legacy_upstream_does_not_break_startup_or_overview(self):
        settings = self.service.store.get("config")
        settings.pop("upstream_identity_base")
        recent, _ = self.service.store.create_job("low_cost", {})
        self.service.store.set_job(recent, "failed", error="POST /admin/groups: HTTP 409 GROUP_EXISTS")
        for malformed in (None, "invalid", "http://[broken"):
            with self.subTest(upstream=malformed):
                self.service.store.put("config", {**settings, "upstream_base": malformed})
                with TestClient(create_app(directory=self.service.directory, start_scheduler=False),
                                cookies=self.client.cookies) as client:
                    overview = client.get("/api/overview")
                    self.assertEqual(overview.status_code, 200, overview.text)
                    self.assertEqual(overview.json()["upstream_identity"], {
                        "current": "", "source_id": "", "migrated": False, "has_routes": False, "candidates": [],
                    })
                    repaired = client.put("/api/config", headers=self.headers,
                                          json={"upstream_base": self.sites.base + "/up"})
                    self.assertEqual(repaired.status_code, 200, repaired.text)

    def test_conflicting_profile_can_adopt_detected_identity_and_recover_all_routes(self):
        low = new_rule("low_cost", "openai", enabled=True)
        best = new_rule("best_source", "openai", enabled=True)
        self.rules(low, best)
        self.assertEqual(self.job("/jobs/sync")["status"], "success")
        fake = self.sites.fake
        previous_groups, previous_accounts, previous_keys = copy.deepcopy((fake.local_groups, fake.accounts, fake.keys))
        original = self.service.config()
        source_id = self.client.get("/api/overview").json()["upstream_identity"]["source_id"]
        self.rules({**low, "enabled": False})  # Low-cost stays paused and best-source is removed.
        base = self.sites.base + "/up-v2"
        saved = self.client.put("/api/config", json={"upstream_base": base, "upstream_site_mode": "new_site"},
                                headers=self.headers)
        self.assertEqual(saved.status_code, 200, saved.text)
        self.assertNotEqual(self.service.config().state_file, original.state_file)
        broken = self.job("/jobs/sync")
        self.assertEqual(broken["status"], "partial", broken)
        error = broken["result"]["errors"][0]["error"]
        self.assertIn("POST /admin/groups: HTTP 409 GROUP_EXISTS", error)
        self.assertIn("沿用原站点身份", error)
        self.assertEqual((fake.local_groups, fake.accounts, fake.keys), (previous_groups, previous_accounts, previous_keys))
        identity = self.client.get("/api/overview").json()["upstream_identity"]
        self.assertFalse(identity["has_routes"])
        candidate, = identity["candidates"]
        self.assertEqual({key: candidate[key] for key in ("identity_base", "source_id", "groups", "stable_groups")},
                         {"identity_base": original.upstream_base, "source_id": source_id, "groups": 1, "stable_groups": 2})

        response = self.client.put("/api/config", json={"upstream_identity_base": candidate["identity_base"]},
                                   headers=self.headers)
        self.assertEqual(response.status_code, 200, response.text)
        current = self.client.get("/api/overview").json()["upstream_identity"]
        self.assertEqual((current["source_id"], current["has_routes"], current["candidates"]), (source_id, True, []))
        self.assertEqual(self.service.config().state_file, original.state_file)
        paused = self.job("/jobs/low-cost")
        self.assertEqual(paused["result"]["decision"], "paused")
        self.assertEqual(fake.accounts, previous_accounts)

        recovered = self.job("/jobs/sync")

        self.assertEqual(recovered["status"], "success", recovered)
        self.assertEqual((recovered["result"]["endpoints_updated"], recovered["result"]["stable"]), (3, {}))
        self.assertEqual(fake.local_groups, previous_groups)
        self.assertEqual(fake.keys, previous_keys)
        self.assertEqual(fake.accounts, [{**account, "credentials": {**account["credentials"], "base_url": base}}
                                         for account in previous_accounts])

    def test_manual_identity_recovery_reuses_masked_keys_from_markers_after_profiles_are_deleted(self):
        self.rules(new_rule("low_cost", "openai", enabled=True), new_rule("best_source", "openai", enabled=True))
        self.assertEqual(self.job("/jobs/sync")["status"], "success")
        self.rules()
        fake = self.sites.fake
        original = self.service.config()
        mappings = copy.deepcopy(State(original).data)
        group_count = len(fake.local_groups)
        accounts = copy.deepcopy(fake.accounts)
        keys = copy.deepcopy(fake.keys)
        shutil.rmtree(self.service.directory / "profiles")
        base = self.sites.base + "/up-v2"
        saved = self.client.put("/api/config", json={"upstream_base": base, "upstream_site_mode": "new_site"},
                                headers=self.headers)
        self.assertEqual(saved.status_code, 200, saved.text)
        self.assertEqual(self.client.get("/api/overview").json()["upstream_identity"]["candidates"], [])
        self.assertEqual(self.client.put("/api/config", json={"upstream_identity_base": original.upstream_base},
                                         headers=self.headers).status_code, 200)
        self.assertEqual(self.service.config().state_file, original.state_file)
        fake.healthy_group_ids.clear()  # Every route is preserved and must use the read-only key fallback.
        handle = fake.handle

        def mask_keys(method, path, headers, body):
            status, result = handle(method, path, headers, body)
            if method == "GET" and urlsplit(path).path == "/up-v2/api/v1/keys":
                for key in result["items"]:
                    key["key"] = "sk-***"
            return status, result

        fake.requests.clear()
        with patch.object(fake, "handle", side_effect=mask_keys):
            recovered = self.job("/jobs/sync")

        self.assertEqual(recovered["status"], "success", recovered)
        self.assertEqual((recovered["result"]["endpoints_updated"], recovered["result"]["warnings"]), (3, []))
        self.assertEqual(len(fake.local_groups), group_count)
        self.assertEqual(fake.accounts, [{**account, "credentials": {**account["credentials"], "base_url": base}}
                                         for account in accounts])
        self.assertEqual(fake.keys, keys)
        self.assertFalse(any(path.startswith("/up-v2/") for _, path, _ in fake.mutations()))
        self.assertTrue(any(method == "GET" and path == f"/up-v2/api/v1/keys/{keys[0]['id']}"
                            for method, path, _ in fake.requests))
        state = State(self.service.config()).data
        self.assertEqual(state["groups"]["7"]["upstream_key_id"], mappings["groups"]["7"]["upstream_key_id"])
        self.assertEqual(state["groups"]["7"]["key_digest"], mappings["groups"]["7"]["key_digest"])
        for strategy in ("low_cost:openai", "best_source:openai"):
            with self.subTest(strategy=strategy):
                for field in ("keys", "key_digest", "upstream_id", "local_group_id", "local_account_id"):
                    self.assertEqual(state[strategy][field], mappings[strategy][field], field)

    def test_removed_preferred_route_remains_discoverable_after_manual_identity_recovery(self):
        self.rules(new_rule("best_source", "openai", enabled=True))
        preferred = self.job("/jobs/best-source")
        self.assertEqual(preferred["status"], "success", preferred)
        self.rules()
        original = self.service.config()
        shutil.rmtree(self.service.directory / "profiles")
        base = self.sites.base + "/up-v2"
        self.service.save_config({"upstream_base": base, "upstream_identity_base": original.upstream_base})
        fake = self.sites.fake
        fake.healthy_group_ids.clear()

        recovered = self.job("/jobs/sync")

        self.assertEqual(recovered["status"], "success", recovered)
        self.assertEqual(recovered["result"]["endpoints_updated"], 1)
        self.assertEqual(State(self.service.config()).data["groups"], {})
        self.assertTrue(self.client.get("/api/overview").json()["upstream_identity"]["has_routes"])
        self.assertEqual(len(fake.accounts), 1)
        self.assertEqual(fake.accounts[0]["id"], preferred["result"]["local_account_id"])
        self.assertEqual(fake.accounts[0]["credentials"]["base_url"], base)

    def test_legacy_disable_setting_is_ignored_on_save_and_startup(self):
        self.service.save_config({"disable_unavailable": True})
        self.assertFalse(self.service.public_config()["disable_unavailable"])
        config = self.service.store.get("config")
        config["disable_unavailable"] = True
        self.service.store.put("config", config)
        self.service.close()
        self.service = Service(self.root / "data", start_scheduler=False)
        self.assertFalse(self.service.public_config()["disable_unavailable"])
        saved = json.loads((self.service.directory / "config.json").read_text(encoding="utf-8"))["config"]
        self.assertFalse(saved["disable_unavailable"])

    def test_key_count_limit_is_pending_and_does_not_block_existing_group_updates(self):
        self.sites.fake.healthy_group_ids = {8}
        self.job("/jobs/sync")
        self.sites.fake.healthy_group_ids = {7, 8, 9}
        self.sites.fake.model_health["model-d"] = "failed"  # newly declared by the upstream group
        self.sites.fake.key_count_limit = True
        job = self.job("/jobs/sync")
        self.assertEqual(job["status"], "success")
        self.assertEqual(job["result"]["errors"], [])
        self.assertEqual(job["result"]["pending"], 2)
        self.assertIn("API_KEY_COUNT_EXCEEDED", job["result"]["warnings"][0]["warning"])
        row = next(row for row in self.service.store.get("groups") if row["upstream_id"] == 8)
        self.assertEqual(row["status"], "active")
        self.assertEqual(row["models"], DECLARED + ["model-d"])

    def test_scope_and_health_changes_keep_active_group_metadata(self):
        self.job("/jobs/sync")
        before = next(row for row in self.service.store.get("groups") if row["upstream_id"] == 7)
        routes = copy.deepcopy((self.sites.fake.local_groups, self.sites.fake.accounts))
        for limits, health in (({}, "healthy"), ({"openai": 0}, "failed")):
            with self.subTest(limits=limits, health=health):
                self.service.save_config({"sync_platform_limits": limits})
                self.sites.fake.health = health
                self.assertEqual(self.job("/jobs/sync")["status"], "success")
                row = next(row for row in self.client.get("/api/groups").json()["items"] if row["upstream_id"] == 7)
                for field in ("status", "models", "local_rate", "local_group_id", "key_id"):
                    self.assertEqual(row[field], before[field], field)
                self.assertEqual((self.sites.fake.local_groups, self.sites.fake.accounts), routes)

    def test_failed_and_deferred_updates_show_installed_group_configuration(self):
        self.job("/jobs/sync")
        before = next(row for row in self.service.store.get("groups") if row["upstream_id"] == 7)
        self.sites.fake.rates["7"] = .5
        self.sites.fake.model_health["model-d"] = "failed"  # newly declared by the upstream group
        self.sites.fake.groups[0]["name"] = "Renamed"
        for failure in (None, SyncError("Key read failed")):
            with self.subTest(failure=bool(failure)):
                options = {"side_effect": failure} if failure else {"return_value": None}
                with patch.object(Synchronizer, "_get_key", **options):
                    self.job("/jobs/sync")
                row = next(row for row in self.client.get("/api/groups").json()["items"] if row["upstream_id"] == 7)
                for field in ("name", "status", "local_group_id", "key_id"):
                    self.assertEqual(row[field], before[field], field)
                # The pending round added the newly declared model to the kept route and refreshed its billing,
                # so the installed models and rate are the new ones.
                self.assertEqual(row["models"], before["models"] + ["model-d"])
                self.assertEqual((row["local_rate"], row["source_rate"]), (.5, .5))
                self.assertEqual(row["reason"], "sync_update_failed" if failure else "pending_upstream_key")

    def test_batch_creation_skips_existing_and_exports_only_encrypted_credentials(self):
        payload = {"users": [{"email": "alice@example.com"},
                             {"email": "new@example.com", "username": "=formula", "password": "new-secret-password"}],
                   "balance": 12.5, "concurrency": 3, "allowed_groups": [1], "request_key": "test-batch-stable"}
        job = self.job("/jobs/batch-users", payload)
        self.assertEqual(job["status"], "success")
        self.assertEqual(job["result"]["skipped"], ["alice@example.com"])
        self.assertEqual(len(job["result"]["created"]), 1)
        self.assertNotIn("new-secret-password", json.dumps(job))
        self.assertEqual(self.sites.fake.users[-1]["role"], "user")
        self.assertEqual(self.sites.fake.users[-1]["balance"], 12.5)
        csv = self.client.get(f"/api/jobs/{job['id']}/credentials.csv")
        self.assertEqual(csv.status_code, 200)
        self.assertIn("new-secret-password", csv.text)
        self.assertIn("'=formula", csv.text)
        second = self.post("/jobs/batch-users", payload).json()["job_id"]
        self.assertEqual(second, job["id"])
        self.assertEqual(len(self.sites.fake.users), 4)
        self.assertNotIn("new-secret-password", self.client.get("/api/logs").text)
        self.assertNotIn(b"new-secret-password", self.service.store.path.read_bytes())
        self.assertTrue(self.sites.fake.user_mutations[-1][3].startswith("flow-create-"))

    def test_batch_rejects_duplicate_email_or_short_password(self):
        self.assertEqual(self.post("/jobs/batch-users", {"users": [{"email": "a@example.com"}, {"email": "A@example.com"}]}).status_code, 400)
        self.assertEqual(self.post("/jobs/batch-users", {"users": [{"email": "a@example.com", "password": "123"}]}).status_code, 400)
        self.assertEqual(len(self.sites.fake.users), 3)

    def test_monthly_reset_at_shanghai_midnight_sets_selected_absolute_balance_once(self):
        with patch("relaydesk.service.utcnow", return_value=datetime(2026, 1, 15, tzinfo=timezone.utc)):
            rule = self.service.save_quota_rule({"enabled": True, "scope": "selected", "user_ids": [2], "amount": 100})
        self.assertEqual(rule["next_run_at"], "2026-01-31T16:00:00+00:00")
        self.service.tick(datetime(2026, 1, 31, 15, 59, 59, tzinfo=timezone.utc))
        self.assertFalse(self.sites.fake.user_mutations)
        due = datetime(2026, 1, 31, 16, tzinfo=timezone.utc)
        self.service.tick(due)
        job = self.service.store.jobs()[0]
        result = await_job(self.service, job["id"])
        self.assertEqual(result["result"]["period"], "2026-02")
        self.assertEqual(self.sites.fake.users[1]["balance"], 100)
        self.assertEqual(self.sites.fake.users[2]["balance"], 23)
        self.assertEqual(self.sites.fake.users[0]["balance"], 500)
        self.sites.fake.users[1]["balance"] = 93
        self.service.tick(due)
        duplicate = self.service.submit("quota_reset", {"rule": rule, "period": "2026-02"})
        await_job(self.service, duplicate)
        self.assertEqual(self.sites.fake.users[1]["balance"], 93)
        self.assertEqual(len(self.sites.fake.user_mutations), 1)

    def test_zero_balance_uses_update_all_employees_excludes_admin(self):
        job = self.job("/jobs/reset-balances", {"confirm": True, "rule": {"amount": 0, "scope": "all"}})
        self.assertEqual(job["status"], "success")
        self.assertEqual([user["balance"] for user in self.sites.fake.users], [500, 0, 0])
        self.assertTrue(all(method == "PUT" for method, _, _, _ in self.sites.fake.user_mutations))

    def test_selected_admin_is_reset_and_manual_reset_requires_confirmation(self):
        self.assertEqual(self.post("/jobs/reset-balances", {"rule": {"scope": "all_members", "amount": 12}}).status_code, 400)
        self.job("/jobs/reset-balances", {"confirm": True, "rule": {"scope": "selected", "user_ids": [1], "amount": 12}})
        self.assertEqual(self.sites.fake.users[0]["balance"], 12)
        self.assertEqual(self.sites.fake.users[1]["balance"], 7.5)

    def test_all_members_includes_admins_and_all_employees_excludes_them(self):
        self.job("/jobs/reset-balances", {"confirm": True, "rule": {"scope": "all_members", "amount": 9}})
        self.assertEqual([user["balance"] for user in self.sites.fake.users], [9, 9, 9])
        self.job("/jobs/reset-balances", {"confirm": True, "rule": {"scope": "all_employees", "amount": 4}})
        self.assertEqual([user["balance"] for user in self.sites.fake.users], [9, 4, 4])
        self.assertEqual(self.client.put("/api/quota", json={"scope": "all"}, headers=self.headers).json()["scope"], "all_employees")

    def test_legacy_include_admins_rule_is_migrated(self):
        rule = self.service.save_quota_rule({"scope": "all", "include_admins": True})
        self.assertEqual(rule["scope"], "all_members")
        self.assertNotIn("include_admins", rule)
        self.service.store.put("quota_rule", {**rule, "scope": "all", "include_admins": False})
        self.service.close()
        self.service = Service(self.root / "data", start_scheduler=False)
        self.assertEqual(self.service.store.get("quota_rule")["scope"], "all_employees")
        self.assertNotIn("include_admins", self.service.store.get("quota_rule"))

    def test_uncertain_delivery_is_not_repeated_after_balance_spending(self):
        self.sites.fake.uncertain_users = {2}
        rule = {**self.service.store.get("quota_rule"), "amount": 100, "scope": "selected", "user_ids": [2]}
        first = await_job(self.service, self.service.submit("quota_reset", {"rule": rule, "period": "2026-02"}))
        self.assertEqual(first["status"], "partial")
        self.assertEqual(self.service.store.receipts()[0]["state"], "uncertain")
        self.sites.fake.users[1]["balance"] = 90
        self.sites.fake.uncertain_users.clear()
        await_job(self.service, self.service.submit("quota_reset", {"rule": rule, "period": "2026-02"}))
        self.assertEqual(self.sites.fake.users[1]["balance"], 90)
        self.assertEqual(len(self.sites.fake.user_mutations), 1)

    def test_scheduled_definite_failure_retries_only_failed_members(self):
        rule = self.service.save_quota_rule({"enabled": True, "scope": "all", "amount": 100})
        self.sites.fake.fail_users = {2}
        period = datetime.now(timezone.utc).astimezone(ZoneInfo(rule["timezone"])).strftime("%Y-%m")
        job = await_job(self.service, self.service.submit("quota_reset", {"rule": rule, "period": period}))
        self.assertEqual(job["status"], "partial")
        end = time.time() + 2
        while not self.service.store.get("quota_retry") and time.time() < end: time.sleep(.01)
        self.assertIsNotNone(self.service.store.get("quota_retry"))
        self.sites.fake.users[2]["balance"] = 91
        self.sites.fake.fail_users.clear()
        self.service.tick(datetime.fromtimestamp(time.time() + 301, timezone.utc))
        retry = next(item for item in self.service.store.jobs() if item["id"] != job["id"])
        await_job(self.service, retry["id"])
        self.assertEqual(self.sites.fake.users[1]["balance"], 100)
        self.assertEqual(self.sites.fake.users[2]["balance"], 91)

    def test_manual_reset_request_key_prevents_double_submission(self):
        body = {"confirm": True, "rule": {"scope": "all", "amount": 5}, "request_key": "same-reset-intent"}
        first = self.job("/jobs/reset-balances", body)
        self.sites.fake.users[1]["balance"] = 3
        second = self.post("/jobs/reset-balances", body).json()["job_id"]
        self.assertEqual(first["id"], second)
        self.assertEqual(self.sites.fake.users[1]["balance"], 3)

    def test_restart_resumes_pending_monthly_job_and_skips_success_and_uncertain(self):
        rule = {**self.service.store.get("quota_rule"), "amount": 77, "scope": "all"}
        store = self.service.store
        job_id, _ = store.create_job("quota_reset", {"rule": rule, "period": "2026-02"})
        store.claim_receipt("2026-02", 2, job_id)
        store.save_reset_summary(job_id, 2, {"period": "2026-02", "state": "running", "amount": 77,
                                             "since": "2026-01-01", "until": "2026-02-01", "balance": 7.5}, {})
        self.service.close()
        self.service = Service(self.root / "data", start_scheduler=False)
        result = await_job(self.service, job_id)
        self.assertEqual(result["result"]["skipped"], [2])
        self.assertEqual(self.sites.fake.users[1]["balance"], 7.5)
        self.assertEqual(self.sites.fake.users[2]["balance"], 77)
        self.assertEqual(next(receipt for receipt in store.receipts() if receipt["user_id"] == 2)["state"], "uncertain")
        # The member whose reset was cut off keeps its summary, marked for review.
        _, items = self.service.store.reset_summary(job_id)
        self.assertEqual({item["user_id"]: item["state"] for item in items}, {2: "uncertain", 3: "success"})

    def test_reset_first_records_each_members_balance_usage_and_models(self):
        now = datetime(2026, 3, 12, 4, tzinfo=timezone.utc)  # 12:00 in Shanghai
        with patch("relaydesk.service.utcnow", return_value=now):
            job = self.job("/jobs/reset-balances", {"confirm": True, "rule": {"scope": "selected", "user_ids": [2, 3], "amount": 100}})
        self.assertEqual(job["status"], "success")
        fake = self.sites.fake
        # Each member is summarized right before that member's own reset.
        self.assertEqual(fake.timeline, [("usage", 2), ("reset", 2), ("usage", 3), ("reset", 3)])
        self.assertEqual(fake.usage_queries[0], {"user_id": "2", "start_date": "2026-03-01", "end_date": "2026-03-12",
                                                 "timezone": "Asia/Shanghai"})
        self.assertEqual(job["result"]["usage"], {"users": 2, "balance": 30.5, "cost": 92.5, "requests": 40,
                                                  "tokens": 20000, "missing": 0})
        listed = self.client.get("/api/quota").json()["summaries"]
        self.assertEqual(len(listed), 1)
        self.assertEqual({key: listed[0][key] for key in ("job_id", "users", "succeeded", "balance", "cost", "requests",
                                                          "tokens", "missing", "since", "until", "amount")},
                         {"job_id": job["id"], "users": 2, "succeeded": 2, "balance": 30.5, "cost": 92.5,
                          "requests": 40, "tokens": 20000, "missing": 0, "since": "2026-03-01",
                          "until": "2026-03-12", "amount": 100})
        detail = self.client.get(f"/api/quota/summaries/{job['id']}").json()
        alice, bob = detail["items"]
        self.assertEqual((alice["email"], alice["balance"], alice["cost"], alice["state"]), ("alice@example.com", 7.5, 92.5, "success"))
        self.assertEqual([model["model"] for model in alice["models"]], ["claude-sonnet-4-5", "gpt-5"])
        self.assertEqual((alice["usage"]["cost"], alice["usage"]["cache_read_tokens"]), (105.0, 6000))
        self.assertEqual((bob["email"], bob["balance"], bob["cost"], bob["models"]), ("bob@example.com", 23, 0, []))
        self.assertIn("重置前 $7.5，本期消费 $92.50", "\n".join(line["message"] for line in self.service.store.logs(job_id=job["id"])))
        self.assertEqual(self.client.get("/api/quota/summaries/" + "0" * 32).status_code, 404)

    def test_monthly_summary_covers_the_closed_month_then_starts_at_the_last_reset(self):
        rule = {**self.service.store.get("quota_rule"), "amount": 50, "scope": "selected", "user_ids": [2]}
        with patch("relaydesk.service.utcnow", return_value=datetime(2026, 1, 31, 16, 0, 5, tzinfo=timezone.utc)):
            await_job(self.service, self.service.submit("quota_reset", {"rule": rule, "period": "2026-02"}))
        self.assertEqual((self.sites.fake.usage_queries[-1]["start_date"], self.sites.fake.usage_queries[-1]["end_date"]),
                         ("2026-01-01", "2026-02-01"))
        last = self.service.store.last_reset(2)
        later = datetime.fromtimestamp(last, timezone.utc) + timedelta(days=3)
        with patch("relaydesk.service.utcnow", return_value=later):
            await_job(self.service, self.service.submit("quota_reset", {"rule": rule}))
        zone = ZoneInfo("Asia/Shanghai")
        self.assertEqual((self.sites.fake.usage_queries[-1]["start_date"], self.sites.fake.usage_queries[-1]["end_date"]),
                         (datetime.fromtimestamp(last, zone).date().isoformat(), later.astimezone(zone).date().isoformat()))

    def test_reset_goes_ahead_when_usage_cannot_be_read(self):
        self.sites.fake.usage_status = 404
        job = self.job("/jobs/reset-balances", {"confirm": True, "rule": {"scope": "all_employees", "amount": 8}})
        self.assertEqual(job["status"], "success")
        self.assertEqual([user["balance"] for user in self.sites.fake.users], [500, 8, 8])
        # A site without the endpoint is asked once, not once per member.
        self.assertEqual(len(self.sites.fake.usage_queries), 1)
        self.assertEqual(job["result"]["usage"]["missing"], 2)
        _, items = self.service.store.reset_summary(job["id"])
        self.assertEqual([(item["balance"], item["cost"], item["usage_error"]) for item in items],
                         [(7.5, None, "本地站点不支持按成员查询用量"), (23, None, "本地站点不支持按成员查询用量")])
        warnings = [line["message"] for line in self.service.store.logs(job_id=job["id"], level="WARNING")]
        self.assertEqual(warnings, ["本地站点不支持按成员查询用量（/admin/dashboard/models），本次只记录重置前余额"])
        self.sites.fake.usage_status = 500
        job = self.job("/jobs/reset-balances", {"confirm": True, "rule": {"scope": "all_employees", "amount": 9}})
        self.assertEqual([user["balance"] for user in self.sites.fake.users], [500, 9, 9])
        self.assertEqual(len(self.sites.fake.usage_queries), 3)
        _, items = self.service.store.reset_summary(job["id"])
        self.assertTrue(all("HTTP 500" in item["usage_error"] for item in items))
        self.assertEqual(self.client.get("/api/quota").json()["summaries"][0]["missing"], 2)

    def test_catchup_only_current_month_after_downtime(self):
        with patch("relaydesk.service.utcnow", return_value=datetime(2026, 1, 5, tzinfo=timezone.utc)):
            self.service.save_quota_rule({"enabled": True, "scope": "all", "amount": 15})
        self.service.tick(datetime(2026, 4, 3, tzinfo=timezone.utc))
        job = await_job(self.service, self.service.store.jobs()[0]["id"])
        self.assertEqual(job["result"]["period"], "2026-04")
        self.assertEqual(len(self.service.store.receipts()), 2)
        self.assertEqual(self.service.store.get("quota_rule")["next_run_at"], "2026-04-30T16:00:00+00:00")

    def test_invalid_settings_and_rule_are_rejected_without_writes(self):
        for values in ({"interval_minutes": 0}, {"target_base": "file:///c:/test"}, {"upstream_auth_mode": []}, {"request_interval": 61}):
            self.assertEqual(self.client.put("/api/config", json=values, headers=self.headers).status_code, 400)
        for values in ({"enabled": True}, {"timezone": "invalid/zone"}, {"scope": []}, {"amount": -1}):
            self.assertEqual(self.client.put("/api/quota", json=values, headers=self.headers).status_code, 400)
        response = self.client.put("/api/config", json={"upstream_password": ""}, headers=self.headers)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(self.service.store.get("config")["upstream_password"], "test-password")

    def test_connection_config_is_frozen_while_task_runs(self):
        entered, release = threading.Event(), threading.Event()
        original = self.service._refresh_users

        def blocked():
            entered.set()
            release.wait(5)
            return original()

        with patch.object(self.service, "_refresh_users", side_effect=blocked):
            job_id = self.service.submit("refresh_users")
            self.assertTrue(entered.wait(2))
            try:
                with self.assertRaises(SyncError):
                    self.service.save_config({"target_base": "http://other.example.com"})
                self.service.save_config({"interval_minutes": 15})
            finally:
                release.set()
            self.assertEqual(await_job(self.service, job_id)["status"], "success")

    def test_month_boundary_handles_year_and_dst(self):
        self.assertEqual(next_month(datetime(2026, 12, 10, tzinfo=timezone.utc), "Asia/Shanghai").isoformat(), "2026-12-31T16:00:00+00:00")
        self.assertEqual(next_month(datetime(2026, 2, 15, tzinfo=timezone.utc), "America/New_York").hour, 5)
        self.assertEqual(next_month(datetime(2026, 3, 15, tzinfo=timezone.utc), "America/New_York").hour, 4)

    def rules(self, *rules):
        return self.service.save_config({"stable_groups": [dict(rule) for rule in rules]})

    def stable(self, key):
        return next(entry for entry in self.client.get("/api/overview").json()["stable_groups"] if entry["key"] == key)

    def test_provider_count_threshold_validation_and_saved_configuration(self):
        for value in (True, -1, 10001, 1.5, "10", None):
            with self.subTest(value=value):
                response = self.client.put("/api/config", json={"providers_min_groups": value}, headers=self.headers)
                self.assertEqual(response.status_code, 400, response.text)
                self.assertEqual(self.service.config().providers_min_groups, 0)
        for value in (0, 1, 10, 10000):
            response = self.client.put("/api/config", json={"providers_min_groups": value}, headers=self.headers)
            self.assertEqual(response.status_code, 200, response.text)
            self.assertEqual(response.json()["providers_min_groups"], value)
            self.assertEqual(self.service.config().providers_min_groups, value)

    def test_tiny_provider_snapshot_blocks_sync_preview_and_both_selectors(self):
        self.sites.fake.healthy_group_ids = {7, 8, 9}
        self.rules(new_rule("low_cost", "openai", enabled=True), new_rule("best_source", "openai", enabled=True))
        self.service.save_config({"providers_min_groups": 2, "max_new_keys": 10})
        first = self.job("/jobs/sync")
        self.assertEqual(first["status"], "success", first)
        before = copy.deepcopy((self.sites.fake.local_groups, self.sites.fake.accounts, self.sites.fake.keys))
        report = self.service.store.get("report")
        fresh = self.sites.fake.providers()
        # A plausible, healthy alternative must not replace the current routes on a truncated response.
        tiny = {**fresh, "items": [next(item for item in fresh["items"] if item["group_id"] == 8)], "total": 1}
        cases = (("/jobs/sync", {}), ("/jobs/sync", {"preview": True}),
                 ("/jobs/low-cost", {}), ("/jobs/best-source", {}),
                 ("/jobs/low-cost", {"upstream_id": 8}), ("/jobs/best-source", {"upstream_id": 8}))
        for endpoint, body in cases:
            with self.subTest(endpoint=endpoint, body=body):
                self.sites.fake.requests.clear()
                with patch.object(self.sites.fake, "providers", return_value=tiny) as fetch:
                    with patch("sync_sub2api.time.sleep") as sleep:
                        failed = self.job(endpoint, body)
                self.assertEqual((failed["status"], fetch.call_count), ("failed", 4))
                self.assertIn("低于全局最少数量 2", failed["error"])
                self.assertTrue(all(delay in sleep.call_args_list for delay in (call(5), call(10), call(20))))
                self.assertEqual(self.sites.fake.mutations(), [])
                self.assertEqual((self.sites.fake.local_groups, self.sites.fake.accounts, self.sites.fake.keys), before)
                self.assertEqual(self.service.store.get("report"), report)
                for strategy in ("low_cost", "best_source"):
                    current = self.stable(f"{strategy}:openai")["status"]
                    self.assertEqual((current["upstream_id"], current["status"]), (7, "active"))
                logs = self.service.store.logs(job_id=failed["id"])
                self.assertEqual(sum(row["message"].startswith("供应商大厅监测渠道数量：1（") for row in logs), 4)

    def test_each_platform_has_its_own_top_n(self):
        config = self.client.get("/api/config").json()
        self.assertEqual((config["sync_platform_limits"], config["stable_groups"]), ({"openai": 0}, []))
        for patch_value in ({"sync_platform_limits": ["openai"]}, {"sync_platform_limits": {"fake": 0}},
                            {"sync_platform_limits": {"openai": -1}}, {"sync_platform_limits": {"openai": True}},
                            {"sync_platform_limits": {"openai": 10001}}, {"sync_platforms": ["openai"]}, {"sync_top_n": 2}):
            response = self.client.put("/api/config", json=patch_value, headers=self.headers)
            self.assertEqual(response.status_code, 400, patch_value)
        response = self.client.put("/api/config", json={"sync_platform_limits": {"gemini": 3, "openai": 0}}, headers=self.headers)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(list(response.json()["sync_platform_limits"].items()), [("openai", 0), ("gemini", 3)])
        self.assertEqual(self.service.config().sync_limits, {"openai": 0, "gemini": 3})

    def test_price_sync_platforms_setting(self):
        self.assertEqual(self.client.get("/api/config").json()["price_sync_platforms"], ["deepseek", "zhipu", "kimi"])
        for value in ("deepseek", ["fake"], [1], None):
            response = self.client.put("/api/config", json={"price_sync_platforms": value}, headers=self.headers)
            self.assertEqual(response.status_code, 400, value)
        response = self.client.put("/api/config", json={"price_sync_platforms": ["kimi", "openai", "kimi"]}, headers=self.headers)
        self.assertEqual(response.json()["price_sync_platforms"], ["openai", "kimi"])
        self.assertEqual(self.service.config().price_sync_platforms, {"openai", "kimi"})
        self.assertEqual(self.job("/jobs/sync")["result"]["pricing_updated"], 0)

    def test_preferred_group_rules_validation_and_defaults(self):
        low, best = new_rule("low_cost", "openai"), new_rule("best_source", "openai")
        invalid = ["x", [{"strategy": "cheap", "platform": "openai"}], [{"strategy": "low_cost", "platform": "fake"}],
                   [low, low], [{**low, "name": "A"}, {**best, "platform": "deepseek", "name": "A"}],
                   [{**low, "name": " "}], [{**low, "enabled": "yes"}], [{**low, "unknown": 1}], [{**best, "top_n": 5}],
                   [{**low, "top_n": 0}], [{**low, "top_n": 101}], [{**low, "top_n": True}], [{**low, "top_n": 2.5}],
                   [{**low, "score_minutes": 0}], [{**low, "score_minutes": 1441}], [{**low, "health_minutes": 0}],
                   [{**low, "retry_minutes": 0}], [{**low, "rank_tolerance": -1}], [{**low, "rank_tolerance": 51}],
                   [{**low, "weights": {**DEFAULT_WEIGHTS, "price": 101}}], [{**low, "weights": dict.fromkeys(DEFAULT_WEIGHTS, 0)}],
                   [{**low, "weights": {"price": 1}}], [{**low, "require_detection": 1}], [{**low, "exclude_keywords": "测试"}],
                   [{**low, "exclude_keywords": ["x" * 51]}], [{**low, "exclude_keywords": [f"k{index}" for index in range(51)]}],
                   [{**best, "keep_top": 0}], [{**best, "keep_top": 101}], [{**best, "check_minutes": 1441}],
                   [{**best, "require_models": "gpt-5"}], [{**low, "require_models": [1]}],
                   [{**best, "require_models": ["x" * 51]}], [{**low, "require_models": [f"m{index}" for index in range(51)]}]]
        for value in invalid:
            response = self.client.put("/api/config", json={"stable_groups": value}, headers=self.headers)
            self.assertEqual(response.status_code, 400, value)
        response = self.client.put("/api/config", json={"stable_groups": [
            {"strategy": "best_source", "platform": "deepseek", "name": " 源站 DS "},
            {**low, "exclude_keywords": [" 测试 ", "", "Azure", "azure", "公益"],
             "require_models": [" gpt-5 ", "GPT-5", "", "codex"]}]}, headers=self.headers)
        self.assertEqual(response.status_code, 200, response.text)
        saved = response.json()["stable_groups"]
        self.assertEqual(saved[0], new_rule("best_source", "deepseek", name="源站 DS"))
        self.assertEqual(saved[0]["require_models"], [])
        self.assertEqual(saved[1]["exclude_keywords"], ["测试", "Azure", "公益"])
        self.assertEqual(saved[1]["require_models"], ["gpt-5", "codex"])
        document = json.loads((self.service.directory / "config.json").read_text(encoding="utf-8"))
        self.assertEqual(document["config"]["stable_groups"], saved)
        overview = self.client.get("/api/overview").json()
        self.assertEqual([(row["key"], row["label"]) for row in overview["stable_groups"]],
                         [("best_source:deepseek", "最优源站 DeepSeek"), ("low_cost:openai", "最低价 OpenAI")])
        self.assertEqual(overview["low_cost_weight_defaults"], DEFAULT_WEIGHTS)
        self.assertEqual(overview["stable_defaults"]["low_cost"]["weights"], DEFAULT_WEIGHTS)
        self.assertEqual(self.post("/jobs/low-cost", {"mode": "rate"}).status_code, 400)
        self.assertEqual(self.post("/jobs/best-source", {"platform": "gemini"}).status_code, 400)

    def test_best_source_job_schedule_and_overview(self):
        self.rules(new_rule("best_source", "openai", enabled=True, check_minutes=7), new_rule("low_cost", "openai"))
        job = self.job("/jobs/best-source")
        self.assertEqual(job["status"], "success", job)
        self.assertEqual((job["result"]["upstream_id"], job["result"]["provider_rank"]), (7, 1))
        self.assertEqual((job["result"]["platform"], job["result"]["label"]), ("openai", "最优源站 OpenAI"))
        entry = self.stable("best_source:openai")
        self.assertEqual(entry["status"]["status"], "active")
        self.assertAlmostEqual(entry["schedule"]["next_rank"] - time.time(), 7 * 60, delta=5)
        self.assertEqual(self.client.get("/api/overview").json()["stats"]["active"], 1)
        when = datetime.now(timezone.utc)
        self.service.store.put("best_source:openai_schedule", {"next_rank": 0})
        with patch.object(self.service, "submit", return_value="mock-job") as submit:
            self.service.tick(when)
            submit.assert_called_once_with("best_source", {"mode": "ranking", "platform": "openai"})
        self.assertEqual(self.service.store.get("best_source:openai_schedule")["next_rank"], when.timestamp() + 60)

    def test_manual_candidate_switch_updates_both_strategies_in_place(self):
        for strategy, endpoint in (("low_cost", "/jobs/low-cost"), ("best_source", "/jobs/best-source")):
            with self.subTest(strategy=strategy):
                self.sites.fake.healthy_group_ids = {7, 8, 9}
                self.rules(new_rule(strategy, "openai", enabled=True))
                first = self.job(endpoint)["result"]
                self.assertEqual(first["upstream_id"], 7)
                self.sites.fake.users[1]["allowed_groups"] = [first["local_group_id"]]
                switched = self.job(endpoint, {"upstream_id": 8})
                self.assertEqual(switched["status"], "success", switched)
                result = switched["result"]
                self.assertEqual((result["upstream_id"], result["decision"], result["switch_reason"]),
                                 (8, "manual", "manual_switch"))
                self.assertEqual(result["requested_upstream_id"], 8)
                self.assertEqual(result["local_group_id"], first["local_group_id"])
                self.assertEqual(result["local_account_id"], first["local_account_id"])
                group = next(row for row in self.sites.fake.local_groups if row["id"] == result["local_group_id"])
                account = next(row for row in self.sites.fake.accounts if row["id"] == result["local_account_id"])
                self.assertEqual((group["status"], group["rate_multiplier"]), ("active", 1.0))
                self.assertEqual((account["status"], account["schedulable"]), ("active", True))
                self.assertEqual(account["group_ids"], [group["id"]])
                self.assertEqual(self.sites.fake.users[1]["allowed_groups"], [group["id"]])
                self.assertEqual(self.stable(f"{strategy}:openai")["status"]["upstream_id"], 8)
                keys = len(self.sites.fake.keys)
                repeated = self.job(endpoint, {"upstream_id": 8})
                self.assertEqual(repeated["result"]["local_group_id"], group["id"])
                self.assertEqual(len(self.sites.fake.keys), keys)
                # A manual choice does not pin the route or bypass later health checks.
                self.sites.fake.healthy_group_ids = {7, 9}
                automatic = self.job(endpoint)["result"]
                self.assertEqual((automatic["upstream_id"], automatic["decision"]), (7, "replaced"))
                self.assertEqual(automatic["local_group_id"], group["id"])

    def test_manual_candidate_switch_rejects_invalid_ids_and_paused_rules(self):
        for strategy, endpoint in (("low_cost", "/jobs/low-cost"), ("best_source", "/jobs/best-source")):
            with self.subTest(strategy=strategy):
                rule = new_rule(strategy, "openai", enabled=True)
                self.rules(rule)
                for value in (None, True, 0, -1, "8", 1.5):
                    response = self.post(endpoint, {"upstream_id": value})
                    self.assertEqual(response.status_code, 400, value)
                self.rules({**rule, "enabled": False})
                self.assertEqual(self.post(endpoint, {"upstream_id": 8}).status_code, 400)
                self.rules(rule)
                self.service.save_config({"sync_accounts": False})
                self.assertEqual(self.post(endpoint, {"upstream_id": 8}).status_code, 400)
                self.service.save_config({"sync_accounts": True})
        self.assertEqual(self.sites.fake.mutations(), [])

    def test_manual_candidate_switch_revalidates_health_before_any_writes(self):
        for strategy, endpoint in (("low_cost", "/jobs/low-cost"), ("best_source", "/jobs/best-source")):
            with self.subTest(strategy=strategy):
                self.sites.fake.healthy_group_ids = {7, 8, 9}
                self.rules(new_rule(strategy, "openai", enabled=True))
                first = self.job(endpoint)["result"]
                self.assertTrue(next(row for row in first["candidates"] if row["upstream_id"] == 8)["eligible"])
                before = copy.deepcopy((self.sites.fake.local_groups, self.sites.fake.accounts, self.sites.fake.keys))
                self.sites.fake.healthy_group_ids = {7, 9}
                self.sites.fake.requests.clear()
                refused = self.job(endpoint, {"upstream_id": 8})
                self.assertEqual(refused["status"], "failed")
                self.assertIn("所选渠道已不符合候选条件", refused["error"])
                self.assertEqual(self.sites.fake.mutations(), [])
                self.assertEqual((self.sites.fake.local_groups, self.sites.fake.accounts, self.sites.fake.keys), before)
                self.assertEqual(self.stable(f"{strategy}:openai")["status"]["upstream_id"], 7)

    def test_manual_candidate_switch_respects_range_and_model_filters(self):
        self.sites.fake.healthy_group_ids = {7, 8, 9}
        for strategy, endpoint in (("low_cost", "/jobs/low-cost"), ("best_source", "/jobs/best-source")):
            rule = new_rule(strategy, "openai", enabled=True)
            self.rules(rule)
            first = self.job(endpoint)["result"]
            limits = {"top_n": 1} if strategy == "low_cost" else {"keep_top": 1}
            variants = [{**rule, **limits}, {**rule, "require_models": ["missing-model"]}]
            if strategy == "low_cost":
                variants.append({**rule, "exclude_keywords": ["bad"]})
            for restricted in variants:
                with self.subTest(strategy=strategy, restricted=restricted):
                    self.rules(restricted)
                    self.sites.fake.requests.clear()
                    job = self.job(endpoint, {"upstream_id": 8})
                    self.assertEqual(job["status"], "failed")
                    self.assertEqual(self.sites.fake.mutations(), [])
                    self.assertEqual(self.stable(f"{strategy}:openai")["status"]["upstream_id"], first["upstream_id"])
            self.rules(rule)
            unknown = self.job(endpoint, {"upstream_id": 9999})
            self.assertEqual(unknown["status"], "failed")

    def test_manual_candidate_without_key_preserves_route_without_fallback(self):
        self.sites.fake.healthy_group_ids = {7, 8, 9}
        for strategy, endpoint in (("low_cost", "/jobs/low-cost"), ("best_source", "/jobs/best-source")):
            with self.subTest(strategy=strategy):
                self.sites.fake.key_count_limit = False
                self.rules(new_rule(strategy, "openai", enabled=True))
                first = self.job(endpoint)["result"]
                before = copy.deepcopy((self.sites.fake.local_groups, self.sites.fake.accounts, self.sites.fake.keys))
                self.sites.fake.key_count_limit = True
                self.sites.fake.requests.clear()
                pending = self.job(endpoint, {"upstream_id": 8})["result"]
                self.assertEqual((pending["pending"], pending["reason"]), (1, "pending_upstream_key"))
                self.assertEqual(pending["requested_upstream_id"], 8)
                self.assertEqual(pending["upstream_id"], first["upstream_id"])
                self.assertEqual((self.sites.fake.local_groups, self.sites.fake.accounts, self.sites.fake.keys), before)
                self.assertFalse(any(path.startswith("/down/") for _, path, _ in self.sites.fake.mutations()))

    def test_manual_candidate_switch_uses_the_rules_own_platform(self):
        self.sites.fake.groups[1]["platform"] = "deepseek"
        self.sites.fake.groups.append({"id": 10, "name": "DeepSeek alternate", "platform": "deepseek",
                                       "status": "active", "rate_multiplier": 1})
        self.sites.fake.healthy_group_ids = {7, 8, 10}
        self.rules(new_rule("best_source", "openai", enabled=True), new_rule("best_source", "deepseek", enabled=True))
        openai = self.job("/jobs/best-source")["result"]
        deepseek = self.job("/jobs/best-source", {"platform": "deepseek"})["result"]
        switched = self.job("/jobs/best-source", {"platform": "deepseek", "upstream_id": 10})
        self.assertEqual(switched["result"]["upstream_id"], 10)
        self.assertEqual(switched["result"]["local_group_id"], deepseek["local_group_id"])
        self.assertEqual(self.stable("best_source:openai")["status"]["upstream_id"], openai["upstream_id"])
        self.sites.fake.requests.clear()
        refused = self.job("/jobs/best-source", {"platform": "openai", "upstream_id": 10})
        self.assertEqual(refused["status"], "failed")
        self.assertEqual(self.sites.fake.mutations(), [])

    def test_rules_on_several_platforms_get_their_own_checks(self):
        self.sites.fake.groups[1]["platform"] = "deepseek"
        self.sites.fake.healthy_group_ids = {7, 8}
        self.rules(new_rule("best_source", "openai", enabled=True), new_rule("best_source", "deepseek", enabled=True))
        openai = self.job("/jobs/best-source")
        deepseek = self.job("/jobs/best-source", {"platform": "deepseek"})
        self.assertEqual((openai["result"]["upstream_id"], deepseek["result"]["upstream_id"]), (7, 8))
        self.assertNotEqual(openai["result"]["local_group_id"], deepseek["result"]["local_group_id"])
        self.assertIn("开始检测最优源站 DeepSeek 分组", [row["message"] for row in self.service.store.logs()])
        sync = self.job("/jobs/sync")
        self.assertEqual(set(sync["result"]["stable"]), {"best_source:openai", "best_source:deepseek"})

    def test_preferred_probe_retries_include_platforms_outside_normal_sync(self):
        self.sites.fake.groups[1]["platform"] = "deepseek"
        self.sites.fake.healthy_group_ids = {7, 8}
        self.rules(new_rule("best_source", "deepseek", enabled=True), new_rule("low_cost", "deepseek", enabled=True))
        fresh = self.sites.fake.providers()
        pending = copy.deepcopy(fresh)
        next(item for item in pending["items"] if item["group_id"] == 8)["availability_unknown"] = True
        self.assertEqual(self.service.config().sync_platforms, {"openai"})
        for endpoint, body in (("/jobs/best-source", {"platform": "deepseek"}),
                               ("/jobs/low-cost", {"platform": "deepseek"}), ("/jobs/sync", {})):
            with self.subTest(endpoint=endpoint):
                with patch.object(self.sites.fake, "providers", side_effect=[pending, fresh]) as fetch:
                    with patch("sync_sub2api.time.sleep") as sleep:
                        job = self.job(endpoint, body)
                self.assertEqual(job["status"], "success", job)
                self.assertEqual(fetch.call_count, 2)
                self.assertIn(call(5), sleep.call_args_list)
                result = job["result"]["stable"]["best_source:deepseek"] if endpoint == "/jobs/sync" else job["result"]
                self.assertEqual(result["upstream_id"], 8)
                self.assertEqual(result["pending"], 0)

    def test_pending_probe_refresh_uses_retry_schedule_without_warning_logs(self):
        self.rules(new_rule("low_cost", "openai", enabled=True, retry_minutes=2))
        first = self.job("/jobs/low-cost")
        for group in self.sites.fake.groups:
            self.sites.fake.provider_overrides[group["id"]] = {"availability_unknown": True}
        self.sites.fake.requests.clear()
        with patch("sync_sub2api.time.sleep") as sleep:
            deferred = self.job("/jobs/low-cost")
        self.assertEqual(deferred["status"], "success")
        self.assertEqual(deferred["result"]["reason"], "probe_refresh_pending")
        self.assertEqual(deferred["result"]["pending"], 1)
        self.assertEqual(deferred["result"]["local_group_id"], first["result"]["local_group_id"])
        self.assertEqual(self.sites.fake.mutations(), [])
        logs = self.service.store.logs(job_id=deferred["id"])
        self.assertTrue(all(row["level"] == "INFO" for row in logs))
        self.assertTrue(any("探测数据待刷新" in row["message"] for row in logs))
        self.assertTrue(all(delay in sleep.call_args_list for delay in (call(5), call(10), call(20))))
        schedule = self.service.store.get("low_cost:openai_schedule")
        self.assertAlmostEqual(schedule["next_rank"] - time.time(), 120, delta=3)

    def test_removed_rule_keeps_its_group_and_stops_scheduling(self):
        self.rules(new_rule("best_source", "openai", enabled=True))
        first = self.job("/jobs/best-source")
        self.sites.fake.requests.clear()
        self.rules()
        self.assertEqual(self.service.store.get("stable_retired"), [])
        self.assertIsNone(self.service.store.get("best_source:openai_schedule"))
        self.assertEqual(self.client.get("/api/overview").json()["stable_groups"], [])
        self.assertEqual(self.post("/jobs/best-source").status_code, 400)
        with patch.object(self.service, "submit", return_value="mock-job") as submit:
            self.service.tick(datetime.now(timezone.utc))
            submit.assert_not_called()
        group = next(row for row in self.sites.fake.local_groups if row["id"] == first["result"]["local_group_id"])
        self.assertEqual(group["status"], "active")
        self.assertEqual(self.sites.fake.accounts[0]["status"], "active")
        self.assertTrue(self.sites.fake.accounts[0]["schedulable"])
        self.assertEqual(self.sites.fake.mutations(), [])
        self.assertIsNone(self.service.store.get("best_source:openai"))
        # Re-adding the rule reuses the same local group and upstream Key.
        self.rules(new_rule("best_source", "openai", enabled=True))
        again = self.job("/jobs/best-source")
        self.assertEqual(again["result"]["local_group_id"], first["result"]["local_group_id"])
        self.assertEqual(len(self.sites.fake.keys), 1)

    def test_paused_rule_and_account_sync_do_not_schedule_or_stop_routes(self):
        rule = new_rule("best_source", "openai", enabled=True)
        self.rules(rule)
        first = self.job("/jobs/best-source")
        group_id, account_id = first["result"]["local_group_id"], first["result"]["local_account_id"]
        for settings in ({"stable_groups": [{**rule, "enabled": False}]},
                         {"stable_groups": [rule], "sync_accounts": False}):
            with self.subTest(settings=settings):
                self.service.save_config(settings)
                with patch.object(self.service, "submit") as submit:
                    self.service.tick(datetime.now(timezone.utc))
                    submit.assert_not_called()
                paused = self.job("/jobs/best-source")
                self.assertEqual((paused["result"]["status"], paused["result"]["decision"]), ("active", "paused"))
                sync = self.job("/jobs/sync")
                self.assertEqual(sync["result"]["stable"], {})
                group = next(row for row in self.sites.fake.local_groups if row["id"] == group_id)
                account = next(row for row in self.sites.fake.accounts if row["id"] == account_id)
                self.assertEqual((group["status"], account["status"], account["schedulable"]), ("active", "active", True))

    def test_no_candidates_keeps_preferred_routes_and_uses_retry_interval(self):
        for strategy, endpoint in (("low_cost", "/jobs/low-cost"), ("best_source", "/jobs/best-source")):
            with self.subTest(strategy=strategy):
                self.sites.fake.healthy_group_ids = {7}
                self.rules(new_rule(strategy, "openai", enabled=True, retry_minutes=2))
                first = self.job(endpoint)
                self.sites.fake.healthy_group_ids = set()
                self.sites.fake.requests.clear()
                deferred = self.job(endpoint)
                self.assertEqual((deferred["result"]["status"], deferred["result"]["pending"]), ("active", 1))
                self.assertEqual(deferred["result"]["reason"], "no_healthy_candidates")
                self.assertEqual(deferred["result"]["local_group_id"], first["result"]["local_group_id"])
                self.assertEqual(self.sites.fake.mutations(), [])
                schedule = self.service.store.get(f"{strategy}:openai_schedule")
                self.assertAlmostEqual(schedule["next_rank"] - time.time(), 120, delta=3)

    def test_legacy_retirement_queue_is_cleared_without_stopping_routes(self):
        self.rules(new_rule("best_source", "openai", enabled=True))
        first = self.job("/jobs/best-source")
        self.service.store.put("config", {**self.service.store.get("config"), "stable_groups": []})
        self.service.store.put("stable_retired", ["best_source:openai"])
        self.sites.fake.requests.clear()
        restored = Service(self.service.directory, start_scheduler=False)
        try:
            self.assertEqual(restored.store.get("stable_retired"), [])
            self.assertIsNone(restored.store.get("best_source:openai_schedule"))
            with patch.object(restored, "submit") as submit:
                restored.tick(datetime.now(timezone.utc))
                submit.assert_not_called()
            group = next(row for row in self.sites.fake.local_groups if row["id"] == first["result"]["local_group_id"])
            self.assertEqual(group["status"], "active")
            self.assertEqual(self.sites.fake.mutations(), [])
        finally:
            restored.close()

    def test_legacy_settings_migrate_to_platform_limits_and_rules(self):
        config = self.service.store.get("config")
        for key in ("sync_platform_limits", "stable_groups"):
            config.pop(key)
        config.update(sync_platforms=["openai", "gemini"], sync_top_n=5, sync_top_scope="per_platform",
                      low_cost_enabled=True, low_cost_name="便宜", low_cost_top_n=8, low_cost_weight_price=60,
                      low_cost_exclude_keywords=["测试"], low_cost_rank_hours=3, best_source_keep_top=4)
        self.service.store.put("config", config)
        self.service.store.put("low_cost", {"status": "active", "local_group_id": 5})
        self.service.store.put("low_cost_schedule", {"next_rank": 123})
        self.service.close()
        self.service = Service(self.root / "data", start_scheduler=False)
        saved = json.loads((self.service.directory / "config.json").read_text(encoding="utf-8"))["config"]
        self.assertFalse([key for key in saved if key.startswith(("low_cost_", "best_source_", "sync_top", "sync_platforms"))])
        self.assertEqual(saved["sync_platform_limits"], {"openai": 5, "gemini": 5})
        low, best = saved["stable_groups"]
        self.assertEqual(low, new_rule("low_cost", "openai", enabled=True, name="便宜", top_n=8, exclude_keywords=["测试"],
                                       weights={**DEFAULT_WEIGHTS, "price": 60}))
        self.assertEqual(best, new_rule("best_source", "openai", keep_top=4))
        self.assertEqual(self.service.store.get("low_cost:openai"), {"status": "active", "local_group_id": 5})
        self.assertEqual(self.service.store.get("low_cost:openai_schedule"), {"next_rank": 123})
        self.assertIsNone(self.service.store.get("low_cost"))

    def test_rules_saved_before_required_models_get_the_default(self):
        older = [{key: value for key, value in new_rule(strategy, "openai", enabled=True).items() if key != "require_models"}
                 for strategy in ("low_cost", "best_source")]
        self.service.store.put("config", {**self.service.store.get("config"), "stable_groups": older})
        self.service.close()
        self.service = Service(self.root / "data", start_scheduler=False)
        saved = json.loads((self.service.directory / "config.json").read_text(encoding="utf-8"))["config"]["stable_groups"]
        self.assertEqual(saved, [new_rule(strategy, "openai", enabled=True) for strategy in ("low_cost", "best_source")])
        self.assertEqual([rule["require_models"] for rule in self.service._rules().values()], [[], []])

    def test_low_cost_job_reports_scores_for_candidates(self):
        self.rules(new_rule("low_cost", "openai", enabled=True))
        job = self.job("/jobs/low-cost")
        self.assertEqual(job["status"], "success", job)
        result = job["result"]
        self.assertEqual(result["score_rank"], 1)
        self.assertIsNotNone(result["score"])
        scored = [row for row in result["candidates"] if row["eligible"]]
        self.assertTrue(all(row["score"] is not None and row["parts"] for row in scored))
        self.assertEqual([row["score_rank"] for row in scored], list(range(1, len(scored) + 1)))

    def test_low_cost_job_and_independent_schedules(self):
        self.rules(new_rule("low_cost", "openai", enabled=True, score_minutes=120, health_minutes=3))
        job = self.job("/jobs/low-cost")
        self.assertEqual(job["status"], "success", job)
        self.assertEqual(job["result"]["upstream_id"], 7)
        entry = self.stable("low_cost:openai")
        self.assertAlmostEqual(entry["schedule"]["next_rank"] - entry["schedule"]["next_health"], 7200 - 180, delta=1)
        self.assertEqual(entry["status"]["status"], "active")
        when = datetime.now(timezone.utc)
        self.service.store.put("low_cost:openai_schedule", {"next_rank": when.timestamp() + 7200, "next_health": 0})
        with patch.object(self.service, "submit", return_value="mock-job") as submit:
            self.service.tick(when)
            submit.assert_called_once_with("low_cost", {"mode": "health", "platform": "openai"})
        self.assertFalse(self.sites.fake.user_mutations)

    def test_existing_settings_migrate_and_keep_retained_key_mapping(self):
        self.job("/jobs/sync")
        previous = self.service.config().state_file.read_bytes()
        config = self.service.store.get("config")
        for field in ("sync_platform_limits", "stable_groups"):
            config.pop(field)
        self.service.store.put("config", config)
        self.service.close()
        self.service = Service(self.root / "data", start_scheduler=False)
        self.assertEqual(self.service.public_config()["sync_platform_limits"], {"openai": 0})
        self.assertEqual([rule["enabled"] for rule in self.service.public_config()["stable_groups"]], [False, False])
        self.assertEqual(self.service.config().state_file.read_bytes(), previous)
        self.assertEqual(len(self.sites.fake.keys), 1)

    def test_low_cost_all_intervals_persist_to_file_and_reschedule(self):
        self.rules(new_rule("low_cost", "openai", enabled=True))
        self.job("/jobs/low-cost")
        rule = new_rule("low_cost", "openai", enabled=True, score_minutes=180, health_minutes=7, retry_minutes=4)
        response = self.client.put("/api/config", json={"stable_groups": [rule]}, headers=self.headers)
        self.assertEqual(response.status_code, 200)
        document = json.loads((self.service.directory / "config.json").read_text(encoding="utf-8"))
        self.assertEqual(document["config"]["stable_groups"], [rule])
        schedule = self.service.store.get("low_cost:openai_schedule")
        self.assertLessEqual(schedule["next_rank"], time.time())
        self.assertLessEqual(schedule["next_health"], time.time())
        self.job("/jobs/low-cost")
        schedule = self.service.store.get("low_cost:openai_schedule")
        self.assertAlmostEqual(schedule["next_rank"] - schedule["next_health"], 3 * 3600 - 7 * 60, delta=1)
        for value in (0, True, 1441):
            response = self.client.put("/api/config", json={"stable_groups": [{**rule, "retry_minutes": value}]}, headers=self.headers)
            self.assertEqual(response.status_code, 400)

    def test_low_cost_pending_key_and_failed_reads_use_configured_retry(self):
        self.rules(new_rule("low_cost", "openai", enabled=True, score_minutes=180, health_minutes=7, retry_minutes=4))
        self.sites.fake.hourly_key_limit = True
        job = self.job("/jobs/low-cost")
        self.assertEqual(job["result"]["pending"], 1)
        schedule = self.service.store.get("low_cost:openai_schedule")
        self.assertAlmostEqual(schedule["next_rank"] - time.time(), 4 * 60, delta=2)
        self.assertAlmostEqual(schedule["next_health"] - time.time(), 4 * 60, delta=2)
        when = datetime.now(timezone.utc)
        self.service.store.put("low_cost:openai_schedule", {"next_rank": 0, "next_health": 0})
        with patch.object(self.service, "submit", return_value="mock-job"):
            self.service.tick(when)
        schedule = self.service.store.get("low_cost:openai_schedule")
        self.assertEqual(schedule["next_rank"], when.timestamp() + 4 * 60)
        self.assertEqual(schedule["next_health"], when.timestamp() + 4 * 60)

    def test_interval_changes_during_detection_are_used_for_the_next_schedule(self):
        rule = new_rule("low_cost", "openai", enabled=True)
        other_rule = new_rule("best_source", "deepseek", enabled=True)
        self.rules(rule, other_rule)
        entered, release = threading.Event(), threading.Event()
        original = LowCostSelector.reconcile

        def blocked(selector, snapshot, **kwargs):
            entered.set()
            release.wait(5)
            return original(selector, snapshot, **kwargs)

        with patch.object(LowCostSelector, "reconcile", new=blocked):
            job_id = self.service.submit("low_cost")
            self.assertTrue(entered.wait(3))
            try:
                with self.assertRaises(SyncError):
                    self.service.submit("low_cost", {"platform": "openai"})
                other = self.service.submit("best_source", {"platform": "deepseek"})
                with self.assertRaises(SyncError):
                    self.rules({**rule, "top_n": 5}, other_rule)
                self.rules({**rule, "score_minutes": 180, "health_minutes": 7, "retry_minutes": 4}, other_rule)
            finally:
                release.set()
            self.assertEqual(await_job(self.service, job_id)["status"], "success")
            await_job(self.service, other)
        schedule = self.service.store.get("low_cost:openai_schedule")
        self.assertAlmostEqual(schedule["next_rank"] - schedule["next_health"], 3 * 3600 - 7 * 60, delta=1)

    def test_web_sync_with_preferred_groups_reuses_keys_and_deactivates_surplus(self):
        # Seed 2 active ordinary groups (#7, #8) + 2 active preferred groups (#7) before hitting key limit.
        self.sites.fake.healthy_group_ids = {7, 8}
        self.service.save_config({"sync_platform_limits": {"openai": 0}, "max_new_keys": 10})
        self.rules(new_rule("low_cost", "openai", enabled=True), new_rule("best_source", "openai", enabled=True))
        first = self.job("/jobs/sync")
        self.assertEqual(first["status"], "success", first)
        self.assertEqual(len(self.sites.fake.keys), 2)
        key7_id = next(key["id"] for key in self.sites.fake.keys if key["group_id"] == 7)
        # Now cap ordinary OpenAI to top 1, make #9 rank #1 (new, needs a key), keep #7 as preferred route
        # while #8 is surplus, and enforce upstream key count limit.
        self.sites.fake.healthy_group_ids = {7, 9}
        self.sites.fake.provider_overrides[9] = {"success_rates": {"1h": 1}}
        self.service.save_config({"sync_platform_limits": {"openai": 1}})
        self.sites.fake.key_count_limit = True
        self.sites.fake.requests.clear()

        synced = self.job("/jobs/sync")

        self.assertEqual(synced["status"], "success", synced)
        self.assertEqual(synced["result"]["pending"], 0)
        self.assertEqual(synced["result"]["reused_keys"], 1)
        self.assertEqual(synced["result"]["deactivated_surplus"], 2)  # ordinary #7 and #8 deactivated
        self.assertEqual(len(self.sites.fake.keys), 2)
        # Preferred groups keep #7's key untouched; only surplus #8's key was reused for #9.
        self.assertEqual(next(key["group_id"] for key in self.sites.fake.keys if key["id"] == key7_id), 7)
        self.assertEqual(next(key["group_id"] for key in self.sites.fake.keys if key["id"] != key7_id), 9)
        ordinary = {row["upstream_id"]: row["status"] for row in self.client.get("/api/groups").json()["items"]}
        self.assertEqual((ordinary[9], ordinary[7], ordinary[8]), ("active", "inactive", "inactive"))
        # Overview active count = 1 ordinary + 2 preferred = 3.
        overview = self.client.get("/api/overview").json()
        self.assertEqual(overview["stats"]["active"], 3)
        self.assertFalse(any(method == "POST" and path.endswith("/keys")
                             for method, path, _ in self.sites.fake.requests))

    def test_preferred_group_reuses_idle_inactive_key_under_key_count_limit(self):
        self.sites.fake.healthy_group_ids = {7, 8}
        self.service.save_config({"sync_platform_limits": {"openai": 0}, "max_new_keys": 10})
        self.job("/jobs/sync")
        # Retire ordinary #8 so its owned upstream key becomes idle (Tier 1), while #7 stays active.
        self.service.save_config({"sync_platform_limits": {"openai": 1}})
        self.sites.fake.healthy_group_ids = {7}
        self.job("/jobs/sync")
        key7_id = next(key["id"] for key in self.sites.fake.keys if key["group_id"] == 7)
        key8_id = next(key["id"] for key in self.sites.fake.keys if key["group_id"] == 8)
        # Enable best_source when #9 is #1 and upstream key count limit is hit: should reuse idle key8, never active key7.
        self.sites.fake.healthy_group_ids = {7, 9}
        self.sites.fake.provider_overrides[9] = {"success_rates": {"1h": 1}}
        self.rules(new_rule("best_source", "openai", enabled=True))
        self.sites.fake.key_count_limit = True

        job = self.job("/jobs/best-source")

        self.assertEqual(job["status"], "success", job)
        self.assertEqual((job["result"]["pending"], job["result"]["upstream_id"]), (0, 9))
        self.assertEqual(next(key["group_id"] for key in self.sites.fake.keys if key["id"] == key7_id), 7)
        self.assertEqual(next(key["group_id"] for key in self.sites.fake.keys if key["id"] == key8_id), 9)

    def test_upgrade_without_failed_group_conflict_keeps_independent_site(self):
        self.assertEqual(self.job("/jobs/sync")["status"], "success")
        original = self.service.config()
        values = self.service.store.get("config")
        values.pop("upstream_identity_base")
        values["upstream_base"] = "https://independent.example"
        self.service.store.put("config", values)
        for status, error in (("failed", "连接失败"), ("partial", "GROUP_EXISTS")):
            job_id, _ = self.service.store.create_job("sync", {})
            self.service.store.set_job(job_id, status, error=error)

        with TestClient(create_app(directory=self.service.directory, start_scheduler=False),
                        cookies=self.client.cookies) as client:
            overview = client.get("/api/overview").json()
        self.assertEqual(overview["config"]["upstream_base"], "https://independent.example")
        self.assertEqual(overview["config"]["upstream_identity_base"], "")
        self.assertEqual(overview["upstream_identity"]["current"], "https://independent.example")
        self.assertEqual([row["identity_base"] for row in overview["upstream_identity"]["candidates"]],
                         [original.upstream_base])

    def test_upgrade_startup_auto_adopts_unique_previous_domain_after_409_lockup(self):
        self.service.save_config({"sync_enabled": True, "max_new_keys": 10})
        enabled = (new_rule("low_cost", "openai", enabled=True), new_rule("best_source", "openai", enabled=True))
        self.rules(*enabled, new_rule("best_source", "anthropic", enabled=False))
        first = self.job("/jobs/sync")
        self.assertEqual(first["status"], "success", first)
        group_ids = [row["id"] for row in self.sites.fake.local_groups]
        account_ids = [row["id"] for row in self.sites.fake.accounts]
        # Simulate pre-upgrade domain switch to /up-v2 without upstream_identity_base, hitting 409 GROUP_EXISTS.
        self.service.save_config({"upstream_base": self.sites.base + "/up-v2", "upstream_site_mode": "new_site"})
        failed = self.job("/jobs/low-cost")
        self.assertEqual(failed["status"], "failed")
        self.assertIn("GROUP_EXISTS", failed["error"])
        future = time.time() + 900
        for key in ("best_source:openai", "best_source:anthropic"):
            self.service.store.put(key + "_schedule", {"conflict_until": future, "next_rank": future})
        self.service.store.put("sync_schedule", {"next_run": future})
        # Remove upstream_identity_base as an older config.json saved before this feature existed.
        config = self.service.store.get("config")
        config.pop("upstream_identity_base", None)
        self.service.store.put("config", config)
        self.service.close()

        # Restarting with the upgraded Service auto-adopts the unique sibling profile.
        restarted_at = time.time()
        self.service = Service(self.root / "data", start_scheduler=False)
        self.client.__exit__(None, None, None)
        self.client = TestClient(create_app(service=self.service))
        self.client.__enter__()
        login = self.client.post("/api/auth/login", json={"password": "test-console-password"})
        self.headers = {"X-CSRF-Token": login.json()["csrf"]}

        self.assertEqual(self.service.public_config()["upstream_identity_base"], self.sites.base + "/up")
        schedule = self.service.store.get("sync_schedule")
        self.assertLessEqual(restarted_at, schedule["next_run"])
        self.assertLessEqual(schedule["next_run"], time.time())
        for strategy in ("low_cost", "best_source"):
            key = strategy + ":openai"
            schedule = self.service.store.get(key + "_schedule")
            self.assertNotIn("conflict_until", schedule)
            self.assertGreaterEqual(schedule["next_rank"], restarted_at)
            self.assertEqual(self.service._due_stable_mode(key), "ranking")
        self.assertEqual(self.service.store.get("best_source:anthropic_schedule"),
                         {"conflict_until": future, "next_rank": future})
        recovered = self.job("/jobs/sync")
        self.assertEqual(recovered["status"], "success", recovered)
        self.assertEqual([row["id"] for row in self.sites.fake.local_groups], group_ids)
        self.assertEqual([row["id"] for row in self.sites.fake.accounts], account_ids)
        self.assertTrue(all(row["credentials"]["base_url"] == self.sites.base + "/up-v2"
                            for row in self.sites.fake.accounts))

        # A later deliberate new_site choice already has upstream_identity_base in config.json and is never overridden on restart.
        self.service.save_config({"upstream_base": self.sites.base + "/up-v3", "upstream_site_mode": "new_site"})
        self.service.close()
        self.service = Service(self.root / "data", start_scheduler=False)
        self.assertEqual(self.service.public_config()["upstream_identity_base"], "")

    def test_group_exists_409_backs_off_preferred_schedule_beyond_retry_minutes(self):
        self.rules(new_rule("low_cost", "openai", enabled=True, retry_minutes=1))
        self.assertEqual(self.job("/jobs/low-cost")["status"], "success")
        self.service.save_config({"upstream_base": self.sites.base + "/up-v2", "upstream_site_mode": "new_site"})
        started = time.time()
        failed = self.job("/jobs/low-cost")
        self.assertEqual(failed["status"], "failed")
        self.assertIn("GROUP_EXISTS", failed["error"])
        schedule = self.service.store.get("low_cost:openai_schedule")
        self.assertGreaterEqual(schedule["next_rank"] - started, 14 * 60)
        self.assertGreaterEqual(schedule["next_health"] - started, 14 * 60)
        self.assertGreaterEqual(schedule["conflict_until"] - started, 14 * 60)
        self.assertIsNone(self.service._due_stable_mode("low_cost:openai", started + 120))

    def test_full_sync_continues_after_preferred_conflict_and_respects_backoff(self):
        low = new_rule("low_cost", "openai", enabled=True)
        best = new_rule("best_source", "openai", enabled=True)
        self.rules(low)
        installed = self.job("/jobs/low-cost")
        self.assertEqual(installed["status"], "success", installed)
        conflicting = next(row for row in self.sites.fake.local_groups if row["id"] == installed["result"]["local_group_id"])
        self.service.save_config({"upstream_base": self.sites.base + "/up-v2", "upstream_site_mode": "new_site"})
        self.rules(low, best)
        key = "low_cost:openai"
        group_path = "/down/api/v1/admin/groups"
        self.sites.fake.requests.clear()

        synced = self.job("/jobs/sync")

        self.assertEqual(synced["status"], "partial", synced)
        self.assertIn("409 GROUP_EXISTS", synced["result"]["errors"][0]["error"])
        self.assertEqual(set(synced["result"]["stable"]), {"best_source:openai"})
        self.assertTrue(any(group["status"] == "active" for group in self.client.get("/api/groups").json()["items"]))
        self.assertEqual(self.service.store.get("report")["errors"], synced["result"]["errors"])
        self.assertEqual(json.loads(self.service.config().report_file.read_text(encoding="utf-8"))["errors"],
                         synced["result"]["errors"])
        schedule = self.service.store.get(key + "_schedule")
        self.assertGreater(schedule["conflict_until"], time.time())
        self.assertTrue(any(method == "POST" and path == group_path and body["name"] == conflicting["name"]
                            for method, path, body in self.sites.fake.requests))
        self.sites.fake.requests.clear()

        in_backoff = self.job("/jobs/sync")

        self.assertEqual(in_backoff["status"], "partial", in_backoff)
        self.assertIn("已暂停重试", in_backoff["result"]["errors"][0]["error"])
        self.assertEqual(set(in_backoff["result"]["stable"]), {"best_source:openai"})
        self.assertEqual(self.service.store.get(key + "_schedule"), schedule)
        self.assertFalse(any(method == "POST" and path == group_path and body["name"] == conflicting["name"]
                             for method, path, body in self.sites.fake.requests))

        manual_conflict = self.job("/jobs/low-cost")
        self.assertEqual(manual_conflict["status"], "failed", manual_conflict)
        self.assertIn("GROUP_EXISTS", manual_conflict["error"])
        self.assertGreater(self.service.store.get(key + "_schedule")["conflict_until"], schedule["conflict_until"])
        conflicting["name"] = "Renamed existing preferred group"
        manual_recovery = self.job("/jobs/low-cost")
        self.assertEqual(manual_recovery["status"], "success", manual_recovery)
        self.assertNotIn("conflict_until", self.service.store.get(key + "_schedule"))

    def test_stale_adoption_expected_config_and_failed_config_write_preserve_session(self):
        self.service.save_config({
            "upstream_auth_mode": "session", "upstream_access_token": "up-token", "upstream_refresh_token": "up-refresh",
        })
        self.assertEqual(self.job("/jobs/sync")["status"], "success")
        state_file = self.service.config().state_file
        state_data = json.loads(state_file.read_text(encoding="utf-8"))
        state_data["sessions"]["upstream"] = {
            "api_url": self.service.config().upstream_api, "identity_api": self.service.config().upstream_identity_api,
            "email": "test@example.com", "access_token": "rotated-access", "refresh_token": "rotated-refresh",
        }
        state_file.write_text(json.dumps(state_data), encoding="utf-8")
        # R5: a failed config.json write must NOT destroy the cached rotated session.
        with patch("relaydesk.configuration.write_private_json", side_effect=OSError("disk full")):
            with self.assertRaises(SyncError):
                self.service.save_config({"upstream_access_token": "new-access", "upstream_refresh_token": "new-refresh"})
        still_cached = json.loads(state_file.read_text(encoding="utf-8"))["sessions"]["upstream"]
        self.assertEqual(still_cached["refresh_token"], "rotated-refresh")

        # R10: explicit manual identity equal to the new live base (/api/v1/) selects the new profile, not old identity.
        saved = self.service.save_config({
            "upstream_base": self.sites.base + "/up-v2",
            "upstream_identity_base": self.sites.base + "/up-v2/api/v1/",
        })
        self.assertEqual(saved["upstream_identity_base"], "")
        self.assertNotEqual(self.service.config().state_file, state_file)

        # R2: stale expected_config in adoption request is rejected atomically.
        response = self.client.put("/api/config", json={
            "upstream_identity_base": self.sites.base + "/up",
            "expected_config": {
                "upstream_base": self.sites.base + "/up-v3",
                "upstream_email": "test@example.com",
                "target_base": self.sites.base + "/down",
            },
        }, headers=self.headers)
        self.assertEqual(response.status_code, 400)
        self.assertIn("刷新后重试", response.json()["error"])

    def test_uncertain_account_write_and_malformed_email_and_ipv6_equivalence(self):
        # R9: equivalent IPv6 literals are rejected as upstream_identity_base == target_base.
        response = self.client.put("/api/config", json={
            "upstream_base": "https://up.example.com",
            "target_base": "http://[::1]:8080",
            "upstream_identity_base": "http://[0:0:0:0:0:0:0:1]:8080",
        }, headers=self.headers)
        self.assertEqual(response.status_code, 400)
        self.assertIn("不能相同", response.json()["error"])

        # R3: lost response after preferred account key PUT marks key_uncertain and prevents reverting to stale key A.
        self.sites.fake.healthy_group_ids = {7, 8}
        self.service.save_config({"max_new_keys": 10})
        self.rules(new_rule("best_source", "openai", enabled=True))
        first = self.job("/jobs/best-source")
        self.assertEqual(first["status"], "success", first)
        account_id = first["result"]["local_account_id"]
        original_secret = self.sites.fake.accounts[0]["credentials"]["api_key"]
        original_handle = self.sites.fake.handle

        def drop_after_commit(method, raw_path, headers, body):
            status, data = original_handle(method, raw_path, headers, body)
            if method == "PUT" and raw_path == f"/down/api/v1/admin/accounts/{account_id}" and "credentials" in (body or {}):
                return 503, None
            return status, data

        self.sites.fake.handle = drop_after_commit
        try:
            uncertain = self.job("/jobs/best-source", {"upstream_id": 8})
        finally:
            self.sites.fake.handle = original_handle
        self.assertEqual(uncertain["status"], "failed")
        switched_secret = self.sites.fake.accounts[0]["credentials"]["api_key"]
        self.assertNotEqual(switched_secret, original_secret)
        self.service.save_config({"upstream_base": self.sites.base + "/up-v2", "upstream_site_mode": "same_site"})
        self.sites.fake.healthy_group_ids = set()
        deferred = self.job("/jobs/best-source")
        self.assertEqual(deferred["status"], "success", deferred)
        # Must NOT overwrite the already-committed key B back to stale key A.
        self.assertEqual(self.sites.fake.accounts[0]["credentials"]["api_key"], switched_secret)
        self.assertEqual(self.sites.fake.accounts[0]["credentials"]["base_url"], self.sites.base + "/up")

        # R8: non-string upstream_email in legacy config.json does not break Service startup or /api/overview.
        corrupt = self.service.store.get("config")
        corrupt["upstream_email"] = None
        self.service.store.put("config", corrupt)
        self.service.close()
        self.service = Service(self.root / "data", start_scheduler=False)
        self.client.__exit__(None, None, None)
        self.client = TestClient(create_app(service=self.service))
        self.client.__enter__()
        login = self.client.post("/api/auth/login", json={"password": "test-console-password"})
        self.headers = {"X-CSRF-Token": login.json()["csrf"]}
        overview = self.client.get("/api/overview")
        self.assertEqual(overview.status_code, 200)
        self.assertEqual(overview.json()["upstream_identity"]["candidates"], [])

    def test_index_cache_busts_static_assets_and_static_files_revalidate(self):
        page = self.client.get("/")
        self.assertEqual(page.status_code, 200)
        self.assertEqual(page.headers.get("cache-control"), "no-cache")
        self.assertRegex(page.text, r'/static/styles\.css\?v=[0-9a-f]{10}')
        self.assertRegex(page.text, r'/static/app\.js\?v=[0-9a-f]{10}')
        for path in ("/static/app.js", "/static/styles.css"):
            asset = self.client.get(path)
            self.assertEqual(asset.status_code, 200)
            self.assertEqual(asset.headers.get("cache-control"), "no-cache")

    def test_save_config_returns_jobs_running_and_stops_sleeping_and_queued_jobs(self):
        # Force load_snapshot into its real 5s retry sleep without patching time.sleep.
        original_handle = self.sites.fake.handle
        entered_retry = threading.Event()

        def stale_providers(method, raw_path, headers, body):
            status, data = original_handle(method, raw_path, headers, body)
            if method == "GET" and "/api/v2/public/providers" in raw_path and isinstance(data, dict):
                data = {**data, "stale": True}
                entered_retry.set()
            return status, data

        self.sites.fake.handle = stale_providers
        try:
            first_id = self.post("/jobs/sync").json()["job_id"]
            self.assertTrue(entered_retry.wait(5), "sync job never fetched providers")
            # Wait for load_snapshot to genuinely enter sleep_interruptible(5).
            deadline = time.time() + 3
            saw_retry_progress = False
            while time.time() < deadline:
                job = self.service.job(first_id)
                if job and (job.get("progress") or {}).get("step", "").startswith("供应商大厅快照过期"):
                    saw_retry_progress = True
                    break
                time.sleep(0.02)
            self.assertTrue(saw_retry_progress, "sync job never entered retry sleep progress step")
            second_id = self.post("/jobs/refresh-users").json()["job_id"]

            # Live settings still save without touching running jobs.
            live = self.client.put("/api/config", json={"interval_minutes": 45}, headers=self.headers)
            self.assertEqual(live.status_code, 200)
            self.assertEqual(live.json()["interval_minutes"], 45)
            self.assertEqual(self.service.job(first_id)["status"], "running")

            # Invalid config returns 400 and does NOT prompt JOBS_RUNNING or stop jobs.
            invalid = self.client.put("/api/config", json={"timeout": 999}, headers=self.headers)
            self.assertEqual(invalid.status_code, 400)
            self.assertNotIn("code", invalid.json())

            # Non-live change without stop_running_jobs returns 409 JOBS_RUNNING with both active jobs.
            busy = self.client.put("/api/config", json={"prefix": "stopped-"}, headers=self.headers)
            self.assertEqual(busy.status_code, 409)
            body = busy.json()
            self.assertEqual(body["code"], "JOBS_RUNNING")
            self.assertEqual([item["id"] for item in body["active_jobs"]], [first_id, second_id])
            self.assertEqual([item["status"] for item in body["active_jobs"]], ["running", "queued"])

            # Confirming stop_running_jobs interrupts the 5s sleep and queued job immediately and saves.
            started = time.monotonic()
            saved = self.client.put("/api/config", json={"prefix": "stopped-", "stop_running_jobs": True},
                                    headers=self.headers)
            elapsed = time.monotonic() - started
            self.assertEqual(saved.status_code, 200, saved.text)
            self.assertLess(elapsed, 3.0)
            self.assertEqual(saved.json()["prefix"], "stopped-")
            self.assertEqual(self.service.job(first_id)["status"], "interrupted")
            self.assertEqual(self.service.job(second_id)["status"], "interrupted")
        finally:
            self.sites.fake.handle = original_handle
        # Worker is healthy and accepts new jobs immediately after stop-and-save.
        followup = self.job("/jobs/refresh-users")
        self.assertEqual(followup["status"], "success")

    def test_stop_running_jobs_aborts_slow_get_socket_and_avoids_settings_lock_deadlock(self):
        # Part A: abort a hung read-only GET socket well before the 30s timeout.
        original_handle = self.sites.fake.handle
        entered_get = threading.Event()
        release_get = threading.Event()

        def slow_get(method, raw_path, headers, body):
            if method == "GET" and raw_path.startswith("/up/api/v1/groups/available"):
                entered_get.set()
                release_get.wait(20)
            return original_handle(method, raw_path, headers, body)

        self.sites.fake.handle = slow_get
        try:
            job_id = self.post("/jobs/sync").json()["job_id"]
            self.assertTrue(entered_get.wait(5), "sync never reached GET /groups/available")
            started = time.monotonic()
            saved = self.client.put("/api/config", json={"prefix": "aborted-get-", "stop_running_jobs": True},
                                    headers=self.headers)
            elapsed = time.monotonic() - started
            self.assertEqual(saved.status_code, 200, saved.text)
            self.assertLess(elapsed, 3.0)
            self.assertEqual(saved.json()["prefix"], "aborted-get-")
            self.assertEqual(self.service.job(job_id)["status"], "interrupted")
        finally:
            release_get.set()
            self.sites.fake.handle = original_handle

        # Part B: draining MUST NOT hold settings_lock while waiting for a worker that acquires settings_lock.
        self.rules(new_rule("best_source", "openai", enabled=True))
        entered_reconcile = threading.Event()
        release_reconcile = threading.Event()
        original_put = self.service.store.put

        def pause_before_settings_lock(key, value):
            result = original_put(key, value)
            if key == "best_source:openai" and isinstance(value, dict) and value.get("decision"):
                entered_reconcile.set()
                release_reconcile.wait(10)
            return result

        save_result = {}

        def run_stop_save():
            try:
                save_result["config"] = self.service.save_config({"prefix": "no-deadlock-", "stop_running_jobs": True})
            except Exception as exc:
                save_result["error"] = exc

        with patch.object(self.service.store, "put", side_effect=pause_before_settings_lock):
            job_id = self.post("/jobs/best-source").json()["job_id"]
            self.assertTrue(entered_reconcile.wait(5), "worker never reached _reconcile_stable settings_lock boundary")
            saver = threading.Thread(target=run_stop_save)
            saver.start()
            deadline = time.time() + 3
            while time.time() < deadline and not self.service.draining:
                time.sleep(0.01)
            self.assertTrue(self.service.draining)
            release_reconcile.set()
            saver.join(timeout=5)
            self.assertFalse(saver.is_alive(), "save_config deadlocked waiting on worker holding/acquiring settings_lock")
        self.assertNotIn("error", save_result)
        self.assertEqual(save_result["config"]["prefix"], "no-deadlock-")
        self.assertEqual(await_job(self.service, job_id)["status"], "success")

    def test_stop_running_jobs_during_quota_reset_finishes_claimed_member_cleanly(self):
        original_handle = self.sites.fake.handle
        entered_first = threading.Event()
        release_first = threading.Event()

        def hold_first_balance(method, raw_path, headers, body):
            if method == "POST" and raw_path == "/down/api/v1/admin/users/2/balance":
                entered_first.set()
                release_first.wait(10)
            return original_handle(method, raw_path, headers, body)

        save_result = {}

        def run_stop_save():
            try:
                save_result["config"] = self.service.save_config({"prefix": "after-reset-", "stop_running_jobs": True})
            except Exception as exc:
                save_result["error"] = exc

        rule = self.service.save_quota_rule({"enabled": True, "timezone": "Asia/Shanghai", "amount": 88,
                                             "scope": "all_employees", "user_ids": []})
        self.sites.fake.handle = hold_first_balance
        saver = None
        try:
            job_id = self.service.submit("quota_reset", {"rule": rule, "period": "2026-09"})
            self.assertTrue(entered_first.wait(5), "quota_reset never reached first member balance POST")
            saver = threading.Thread(target=run_stop_save)
            saver.start()
            deadline = time.time() + 3
            while time.time() < deadline:
                token = self.service.job_cancels.get(job_id)
                if self.service.draining and token is not None and token.is_cancelled():
                    break
                time.sleep(0.01)
            self.assertTrue(self.service.draining)
            self.assertTrue(self.service.job_cancels[job_id].is_cancelled())
            release_first.set()
            saver.join(timeout=5)
            self.assertFalse(saver.is_alive())
        finally:
            release_first.set()
            if saver is not None:
                saver.join(timeout=5)
            self.sites.fake.handle = original_handle

        self.assertNotIn("error", save_result)
        self.assertEqual(save_result["config"]["prefix"], "after-reset-")
        job = self.service.job(job_id)
        self.assertEqual(job["status"], "interrupted")
        # Member 2 was already claimed & mid-POST: must finish cleanly as success (never running/uncertain).
        self.assertEqual(self.sites.fake.users[1]["balance"], 88)
        # Member 3 was NOT claimed yet: must remain untouched.
        self.assertEqual(self.sites.fake.users[2]["balance"], 23)
        receipts = {(row["period"], row["user_id"]): row["state"] for row in self.service.store.receipts()}
        self.assertEqual(receipts.get(("2026-09", 2)), "success")
        self.assertNotIn(("2026-09", 3), receipts)
        totals, items = self.service.store.reset_summary(job_id)
        self.assertEqual(totals["succeeded"], 1)
        self.assertEqual([(item["user_id"], item["state"]) for item in items], [(2, "success")])
        # Monthly retry must be scheduled and accepted by tick for remaining employees.
        retry = self.service.store.get("quota_retry")
        self.assertIsNotNone(retry)
        self.assertEqual(retry["period"], "2026-09")

    def test_stop_running_jobs_validation_and_draining_blocks_submit_and_tick(self):
        bad = self.client.put("/api/config", json={"stop_running_jobs": "yes"}, headers=self.headers)
        self.assertEqual(bad.status_code, 400)
        self.assertIn("停止任务参数无效", bad.json()["error"])

        rule = self.service.save_quota_rule({"enabled": True, "scope": "all_employees", "amount": 50})
        due_retry = {
            "period": "2026-09", "rule": rule, "rule_version": self.service._quota_rule_version(),
            "target_base": self.service.config().target_base, "retry_at": 0,
        }
        self.service.store.put("quota_retry", due_retry)
        self.service.save_config({"sync_enabled": True})
        self.service.store.put("sync_schedule", {"next_run": 0})
        with self.service.pending_lock:
            self.service.draining = True
        try:
            with self.assertRaisesRegex(SyncError, "正在停止任务并保存配置"):
                self.service.submit("sync")
            with patch.object(self.service, "submit", side_effect=AssertionError("tick must not call submit while draining")):
                self.service.tick(datetime(2026, 9, 2, tzinfo=timezone.utc))
            # F13: due quota_retry must remain intact while draining.
            self.assertEqual(self.service.store.get("quota_retry"), due_retry)
        finally:
            with self.service.pending_lock:
                self.service.draining = False

    def test_audit_regressions_atomic_reset_stale_save_usage_cancel_route_and_retry(self):
        # F1: confirmed balance reset rejects a stale expected_target_base atomically.
        self.service.save_quota_rule({"enabled": True, "scope": "selected", "user_ids": [2], "amount": 50})
        rejected_reset = self.post("/jobs/reset-balances", {
            "confirm": True, "rule": {"amount": 0},
            "expected_target_base": self.sites.base + "/other-down",
        })
        self.assertEqual(rejected_reset.status_code, 400)
        self.assertIn("本地站点已变更", rejected_reset.json()["error"])
        self.assertEqual(self.sites.fake.users[1]["balance"], 7.5)

        # F2 & F6: stale expected_config revision fails BEFORE cancelling a newer running job.
        old_revision = self.client.get("/api/overview").json()["config_revision"]
        self.service.save_config({"prefix": "newer-"})
        original_handle = self.sites.fake.handle
        entered_sync = threading.Event()
        release_sync = threading.Event()

        def hold_sync(method, raw_path, headers, body):
            if method == "GET" and raw_path.startswith("/up/api/v1/groups/available"):
                entered_sync.set()
                release_sync.wait(10)
            return original_handle(method, raw_path, headers, body)

        self.sites.fake.handle = hold_sync
        try:
            newer_job_id = self.post("/jobs/sync").json()["job_id"]
            self.assertTrue(entered_sync.wait(5))
            stale_save = self.client.put("/api/config", json={
                "prefix": "stale-",
                "stop_running_jobs": True,
                "expected_config": {"revision": old_revision},
            }, headers=self.headers)
            self.assertEqual(stale_save.status_code, 400)
            self.assertIn("刷新后重试", stale_save.json()["error"])
            # Newer running job must NOT have been cancelled by the rejected stale save.
            self.assertFalse(self.service.job_cancels[newer_job_id].is_cancelled())
            release_sync.set()
            self.assertEqual(await_job(self.service, newer_job_id)["status"], "success")
        finally:
            release_sync.set()
            self.sites.fake.handle = original_handle
        self.assertEqual(self.service.public_config()["prefix"], "newer-")

        # F3: stopping while member_usage GET is pending aborts before claiming receipt or sending balance POST.
        entered_usage = threading.Event()
        release_usage = threading.Event()

        def hold_usage(method, raw_path, headers, body):
            if method == "GET" and "/admin/dashboard/models" in raw_path:
                entered_usage.set()
                release_usage.wait(10)
            return original_handle(method, raw_path, headers, body)

        self.sites.fake.handle = hold_usage
        self.sites.fake.user_mutations.clear()
        try:
            rule = self.service.save_quota_rule({"enabled": True, "scope": "all_employees", "amount": 99})
            usage_job_id = self.service.submit("quota_reset", {"rule": rule, "period": "2026-10"})
            self.assertTrue(entered_usage.wait(5))
            saved = self.client.put("/api/config", json={"prefix": "stop-usage-", "stop_running_jobs": True},
                                    headers=self.headers)
            self.assertEqual(saved.status_code, 200, saved.text)
            self.assertEqual(self.service.job(usage_job_id)["status"], "interrupted")
            self.assertFalse(self.sites.fake.user_mutations, "balance POST must NOT start after stop during usage GET")
            self.assertFalse(self.service.store.receipts(), "no dangling running receipt may remain")
        finally:
            release_usage.set()
            self.sites.fake.handle = original_handle

        # F5: interrupted monthly reset must NOT overwrite a newer quota_rule with a stale quota_retry.
        old_rule = self.service.save_quota_rule({"enabled": True, "scope": "all_employees", "amount": 100})
        entered_post = threading.Event()
        release_post = threading.Event()

        def hold_post(method, raw_path, headers, body):
            if method == "POST" and raw_path == "/down/api/v1/admin/users/2/balance":
                entered_post.set()
                release_post.wait(10)
            return original_handle(method, raw_path, headers, body)

        self.sites.fake.handle = hold_post
        saver = None
        try:
            job_id = self.service.submit("quota_reset", {"rule": old_rule, "period": "2026-11"})
            self.assertTrue(entered_post.wait(5))
            # Save a newer rule while the old job is running.
            self.service.save_quota_rule({"enabled": True, "scope": "selected", "user_ids": [2], "amount": 25})
            saver = threading.Thread(
                target=lambda: self.service.save_config({"prefix": "after-rule-change-", "stop_running_jobs": True}))
            saver.start()
            deadline = time.time() + 3
            while time.time() < deadline:
                token = self.service.job_cancels.get(job_id)
                if self.service.draining and token is not None and token.is_cancelled():
                    break
                time.sleep(0.01)
            release_post.set()
            saver.join(timeout=5)
            self.assertFalse(saver.is_alive())
            self.assertEqual(self.service.job(job_id)["status"], "interrupted")
            self.assertIsNone(self.service.store.get("quota_retry"), "superseded rule must not resurrect quota_retry")
        finally:
            release_post.set()
            if saver is not None:
                saver.join(timeout=5)
            self.sites.fake.handle = original_handle

        # F4: stopping during preferred route account PUT still completes the coupled group PUT atomically.
        self.sites.fake.healthy_group_ids = {7, 8}
        self.service.save_config({"max_new_keys": 10})
        self.rules(new_rule("best_source", "openai", enabled=True))
        first = self.job("/jobs/best-source")
        self.assertEqual(first["status"], "success", first)
        account_id = first["result"]["local_account_id"]
        group_id = first["result"]["local_group_id"]
        entered_acct_put = threading.Event()
        release_acct_put = threading.Event()

        def hold_acct_put(method, raw_path, headers, body):
            if method == "PUT" and raw_path == f"/down/api/v1/admin/accounts/{account_id}":
                entered_acct_put.set()
                release_acct_put.wait(10)
            return original_handle(method, raw_path, headers, body)

        self.sites.fake.handle = hold_acct_put
        saver = None
        try:
            switch_id = self.post("/jobs/best-source", {"upstream_id": 8}).json()["job_id"]
            self.assertTrue(entered_acct_put.wait(5))
            saver = threading.Thread(
                target=lambda: self.service.save_config({"prefix": "route-atomic-", "stop_running_jobs": True}))
            saver.start()
            deadline = time.time() + 3
            while time.time() < deadline:
                token = self.service.job_cancels.get(switch_id)
                if self.service.draining and token is not None and token.is_cancelled():
                    break
                time.sleep(0.01)
            release_acct_put.set()
            saver.join(timeout=5)
            self.assertFalse(saver.is_alive())
            acct = next(item for item in self.sites.fake.accounts if item["id"] == account_id)
            grp = next(item for item in self.sites.fake.local_groups if item["id"] == group_id)
            # Account and group must agree on the switched upstream group #8.
            self.assertIn("#8", grp["description"])
            self.assertEqual(sorted(acct["credentials"]["model_mapping"]), sorted(grp["model_allowlist"]["models"]))
        finally:
            release_acct_put.set()
            if saver is not None:
                saver.join(timeout=5)
            self.sites.fake.handle = original_handle

        # F7 & R6: transient config/storage errors during early-cancelled queued job cleanup must NOT strand busy.
        self.service.busy.add("fake-early")
        self.service.pending_kinds.add("refresh_users")
        self.service.cancelled_jobs.add("fake-early")
        with patch.object(self.service, "redact", side_effect=OSError("config read locked")):
            self.service._run_job("fake-early", "refresh_users", {})
        self.assertNotIn("fake-early", self.service.busy)
        self.assertNotIn("refresh_users", self.service.pending_kinds)

        # R2: IncompleteRead on a balance mutation marks receipt & summary uncertain instead of leaving 'running'.
        import http.client
        rule_r2 = self.service.save_quota_rule({"enabled": True, "scope": "selected", "user_ids": [2], "amount": 0})
        with patch("urllib.request.OpenerDirector.open") as mocked_open:
            class _FakeResp:
                headers = {}
                def __init__(self, body, fail_read=False):
                    self._body, self._fail = body, fail_read
                def read(self, _limit=-1):
                    if self._fail:
                        raise http.client.IncompleteRead(b'{"code":0')
                    return self._body
                def __enter__(self): return self
                def __exit__(self, *args): return False

            users_payload = json.dumps({"code": 0, "data": {"items": [
                {"id": 2, "email": "alice@example.com", "role": "user", "balance": 10.0}], "total": 1}}).encode()
            models_payload = json.dumps({"code": 0, "data": {"models": []}}).encode()
            mocked_open.side_effect = [
                _FakeResp(users_payload),
                _FakeResp(models_payload),
                _FakeResp(b"", fail_read=True),
                _FakeResp(users_payload),
            ]
            job_r2 = await_job(self.service, self.service.submit("quota_reset", {"rule": rule_r2, "period": "2026-12"}))
        self.assertEqual(job_r2["status"], "partial")
        receipts_r2 = {(row["period"], row["user_id"]): row["state"] for row in self.service.store.receipts()}
        self.assertEqual(receipts_r2.get(("2026-12", 2)), "uncertain")

        # R7: Service.close() preserves queued quota_reset jobs as 'queued' so restart recovery resumes them.
        close_dir = Path(tempfile.mkdtemp(prefix="flow-close-r7-"))
        self.addCleanup(shutil.rmtree, close_dir, True)
        svc = Service(close_dir, start_scheduler=False)
        self.sites.configure(svc)
        gate_enter = threading.Event()
        gate_release = threading.Event()
        orig = self.sites.fake.handle

        def hold_r7(method, raw_path, headers, body):
            if method == "GET" and raw_path.startswith("/up/api/v1/groups/available"):
                gate_enter.set()
                gate_release.wait(10)
            return orig(method, raw_path, headers, body)

        self.sites.fake.handle = hold_r7
        try:
            svc.submit("sync")
            self.assertTrue(gate_enter.wait(5))
            q_rule = svc.save_quota_rule({"enabled": True, "scope": "all_employees", "amount": 50})
            queued_reset_id = svc.submit("quota_reset", {"rule": q_rule, "period": "2027-01"})
            svc.close()
        finally:
            gate_release.set()
            self.sites.fake.handle = orig
        self.assertEqual(svc.store.job(queued_reset_id)["status"], "queued")
        restarted = Service(close_dir, start_scheduler=False)
        try:
            self.assertEqual(await_job(restarted, queued_reset_id)["status"], "success")
        finally:
            restarted.close()

        # R8: stopping during target pacing before route deactivation must NOT dispatch writes after cancellation.
        self.service.save_config({"request_interval": 10.0, "timeout": 2})
        from sync_sub2api import CancellationToken, JobCancelled, set_cancel_token
        cfg = self.service.config()
        eng = Synchronizer(cfg, State(cfg))
        eng.target.last_request_at = time.monotonic()
        tok = CancellationToken()
        set_cancel_token(tok)
        dispatched = []
        try:
            with patch.object(eng.target, "request", side_effect=lambda *a, **kw: dispatched.append(a)):
                threading.Timer(0.1, tok.cancel).start()
                started_r8 = time.monotonic()
                with self.assertRaises(JobCancelled):
                    eng._deactivate_route(7, {"id": 11, "status": "active", "name": "G"}, None,
                                          reason="outside_sync_top_n", report={"actions": [], "errors": []})
                self.assertLess(time.monotonic() - started_r8, 2.0)
                self.assertFalse(dispatched)
        finally:
            set_cancel_token(None)
            self.service.save_config({"request_interval": 0.0, "timeout": 30})

    def test_same_site_target_lan_switch_and_target_identity_recovery_reuse_keys(self):
        self.sites.fake.healthy_group_ids = {7}
        self.assertEqual(self.job("/jobs/sync")["status"], "success")
        self.assertEqual(self.job("/jobs/refresh-users")["status"], "success")
        self.service.save_quota_rule({"enabled": True, "scope": "selected", "user_ids": [2], "amount": 50})
        original_profile = self.service.config().state_file
        original_target = self.service.public_config()["target_base"]
        self.assertEqual(self.client.get("/api/overview").json()["stats"]["keys"], 1)

        # Disable local group 7 (leaving account active -> orphaned active account) and switch target to LAN URL.
        self.sites.fake.local_groups[-1]["status"] = "inactive"
        switched = self.client.put("/api/config", json={"target_base": self.sites.base + "/down-lan"}, headers=self.headers)
        self.assertEqual(switched.status_code, 200, switched.text)
        self.assertEqual(switched.json()["target_base"], self.sites.base + "/down-lan")
        self.assertEqual(switched.json()["target_identity_base"], original_target)
        self.assertEqual(self.service.config().state_file, original_profile)
        self.assertTrue(self.service.store.get("quota_rule")["enabled"])
        self.assertTrue(self.service.store.get("users"))

        # Syncing healthy group 8 under key_count_limit reuses the old key seamlessly via the preserved target_id!
        self.sites.fake.healthy_group_ids = {8}
        self.sites.fake.key_count_limit = True
        reused_sync = self.job("/jobs/sync")
        self.assertEqual(reused_sync["status"], "success", reused_sync)
        self.assertEqual((reused_sync["result"]["pending"], reused_sync["result"]["reused_keys"]), (0, 1))
        self.assertEqual(self.client.get("/api/overview").json()["stats"]["keys"], 1)

        # Simulate switching to new_site target URL, discovering local groups with 0 keys, then adopting via API.
        split = self.client.put("/api/config", json={
            "target_base": self.sites.base + "/down-lan2", "target_site_mode": "new_site",
        }, headers=self.headers)
        self.assertEqual(split.status_code, 200, split.text)
        self.assertNotEqual(self.service.config().state_file, original_profile)
        self.sites.fake.healthy_group_ids = {9}
        blocked = self.job("/jobs/sync")
        self.assertEqual(blocked["result"]["pending"], 1)
        overview = self.client.get("/api/overview").json()
        self.assertEqual(overview["stats"]["keys"], 0)
        self.assertFalse(overview["target_identity"]["has_keys"])
        self.assertEqual(overview["target_identity"]["candidates"][0]["identity_base"], original_target)
        self.assertGreaterEqual(overview["target_identity"]["candidates"][0]["matched_groups"], 1)

        adopted = self.client.put("/api/config", json={
            "target_identity_base": original_target,
            "expected_config": {
                "upstream_base": overview["config"]["upstream_base"],
                "upstream_email": overview["config"]["upstream_email"],
                "target_base": overview["config"]["target_base"],
                "revision": overview["config_revision"],
            },
        }, headers=self.headers)
        self.assertEqual(adopted.status_code, 200, adopted.text)
        self.assertEqual(self.service.config().state_file, original_profile)
        self.assertTrue(self.client.get("/api/overview").json()["target_identity"]["has_keys"])


if __name__ == "__main__":
    unittest.main()
