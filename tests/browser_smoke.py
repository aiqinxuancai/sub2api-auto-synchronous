"""Exercise the UI in Chrome against isolated local Sub2API fixtures."""

import json
import socket
import sys
import tempfile
import threading
import time
from pathlib import Path

import uvicorn
from playwright.sync_api import sync_playwright, expect

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from relaydesk.service import Service
from relaydesk.web import create_app
from test_web import LocalSites, await_job


def assert_text_contrast(locator, background):
    ratio = locator.evaluate(r"""(text, background) => {
        const luminance = color => color.match(/[\d.]+/g).slice(0, 3)
          .map(channel => Number(channel) / 255)
          .map(channel => channel <= .04045 ? channel / 12.92 : ((channel + .055) / 1.055) ** 2.4)
          .reduce((sum, channel, index) => sum + channel * [.2126, .7152, .0722][index], 0);
        const foreground = luminance(getComputedStyle(text).color);
        const backdrop = luminance(getComputedStyle(text.closest(background)).backgroundColor);
        return (Math.max(foreground, backdrop) + .05) / (Math.min(foreground, backdrop) + .05);
    }""", background)
    assert ratio >= 4.5, f"Text contrast {ratio:.2f}:1 against {background}"


def main():
    root = Path(__file__).resolve().parent.parent
    artifacts = root / ".cache" / "browser"
    artifacts.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory() as folder:
        sites = LocalSites()
        base = Path(folder)
        service = Service(base / "web", start_scheduler=False)
        sites.configure(service)
        service.save_config({"sync_enabled": False, "max_new_keys": 30,
                             "sync_platform_limits": {"openai": 0, "anthropic": 0, "gemini": 0}})
        names = ["Claude · 稳定专线", "GPT · 团队标准", "Gemini · 高速通道", "Claude · 代码助手", "GPT · 轻量任务", "Gemini · 长文本", "Claude · 研发团队", "GPT · 通用推理", "Gemini · 共享池"]
        for offset, name in enumerate(names, 10):
            sites.fake.groups.append({"id": offset, "name": name, "platform": ["anthropic", "openai", "gemini"][offset % 3], "status": "active", "rate_multiplier": round(0.1 * (offset - 8), 2)})
            sites.fake.healthy_group_ids.add(offset)
        app = create_app(service=service)
        sock = socket.socket(); sock.bind(("127.0.0.1", 0)); sock.listen(128)
        port = sock.getsockname()[1]
        server = uvicorn.Server(uvicorn.Config(app, log_level="error", access_log=False))
        thread = threading.Thread(target=lambda: server.run(sockets=[sock]), daemon=True); thread.start()
        deadline = time.time() + 10
        while not server.started and time.time() < deadline: time.sleep(.05)
        errors = []
        try:
            with sync_playwright() as playwright:
                browser = playwright.chromium.launch(executable_path=r"C:\Program Files\Google\Chrome\Application\chrome.exe", headless=True)
                page = browser.new_page(viewport={"width": 1512, "height": 1000}, device_scale_factor=1)
                page.on("pageerror", lambda error: errors.append(str(error)))
                page.goto(f"http://127.0.0.1:{port}")
                expect(page.locator("#auth-title")).to_have_text("从这里，开始流畅")
                page.screenshot(path=str(artifacts / "login.png"), full_page=True)
                page.fill("#auth-password", "browser-test-password")
                page.fill("#auth-confirm", "browser-test-password")
                page.click(".auth-submit")
                expect(page.locator("#workspace")).to_be_visible()
                page.click('[data-page="settings"]')
                page.click('[data-test="upstream"]')
                expect(page.locator("#test-upstream-result")).to_contain_text("连接成功", timeout=15000)
                page.click('[data-test="target"]')
                expect(page.locator("#test-target-result")).to_contain_text("连接成功", timeout=15000)
                page.screenshot(path=str(artifacts / "settings.png"), full_page=True)
                page.click('[data-page="overview"]')
                page.click("#preview-sync")
                expect(page.locator("#job-dialog")).to_be_visible(timeout=15000)
                expect(page.locator("#job-detail-content")).to_contain_text("本次为预览")
                expect(page.locator("#job-detail-content .job-log")).to_contain_text("开始同步预览")
                page.locator("#job-dialog [data-close]").click()
                assert not sites.fake.keys
                # Hold the first group creation so the running job's live status can be inspected.
                original_handle, held = sites.fake.handle, []

                def slow_handle(method, path, headers, body):
                    if method == "POST" and path.endswith("/admin/groups") and not held:
                        held.append(path); time.sleep(6)
                    return original_handle(method, path, headers, body)

                sites.fake.handle = slow_handle
                page.click("#sync-now")
                page.click("#active-job-detail")
                running = page.locator("#job-detail-content .job-progress")
                expect(running).to_contain_text("等待响应 · 本地 POST /admin/groups", timeout=10000)
                expect(running).to_contain_text("同步分组")
                expect(running).to_contain_text("1 / 10")
                expect(page.locator("#job-detail-content .job-log")).to_contain_text("开始同步可用分组")
                expect(page.locator("#job-detail-content")).to_contain_text("已运行")
                page.screenshot(path=str(artifacts / "job-running.png"))
                expect(page.locator("#job-detail-content .job-log")).to_contain_text("任务完成", timeout=20000)
                expect(page.locator("#job-detail-content .job-progress")).to_have_count(0)
                page.locator("#job-dialog [data-close]").click()
                sites.fake.handle = original_handle
                expect(page.locator("#stat-active")).to_have_text("10", timeout=15000)
                assert len(sites.fake.keys) == 10
                page.click('[data-page="settings"]')
                expect(page.locator('#stable-rules')).to_contain_text("还没有优选分组")
                page.locator('[data-platform="anthropic"]').uncheck()
                page.locator('[data-platform="gemini"]').uncheck()
                expect(page.locator('[data-platform-limit="gemini"]')).to_be_disabled()
                page.fill('[data-platform-limit="openai"]', "2")
                page.locator('details.advanced summary').click()
                page.locator('[name="providers_min_groups"]').fill("2")
                expect(page.locator('[data-price-platform="deepseek"]')).to_be_checked()
                expect(page.locator('[data-price-platform="openai"]')).not_to_be_checked()
                page.locator('[data-price-platform="kimi"]').uncheck()
                page.click("#stable-add")
                expect(page.locator("#stable-dialog")).to_be_visible()
                page.locator('.strategy-choice:has([value="low_cost"])').click()
                page.locator('#stable-platforms label:has([value="openai"])').click()
                expect(page.locator("#stable-name")).to_have_value("最低价 OpenAI")
                page.screenshot(path=str(artifacts / "stable-dialog.png"))
                page.click("#stable-confirm")
                expect(page.locator("#stable-dialog")).not_to_be_visible()
                rule = page.locator('.stable-rule[data-strategy="low_cost"][data-platform="openai"]')
                expect(rule.locator('.stable-rule-body')).to_be_hidden()
                expect(rule.locator('.stable-rule-name')).to_have_text("最低价 OpenAI")
                expect(rule.locator('.stable-rule-meta')).to_contain_text("最低价 · OpenAI · 前 10 名评分")
                expect(page.locator("#stable-count")).to_have_text("1")
                page.click("#stable-add")
                expect(page.locator('#stable-platforms input[value="openai"]')).to_be_disabled()
                expect(page.locator("#stable-platforms")).to_contain_text("OpenAI · 已添加")
                page.locator("#stable-dialog [data-close]").first.click()
                rule.locator(".stable-rule-toggle").click()
                expect(rule.locator('.stable-rule-body')).to_be_visible()
                rule.locator('[data-field="score_minutes"]').fill("20")
                rule.locator('[data-field="health_minutes"]').fill("3")
                rule.locator('[data-field="retry_minutes"]').fill("2")
                rule.locator('[data-field="exclude_keywords"]').fill("Alpha，测试, 公益")
                rule.locator('[data-field="require_models"]').fill(" MODEL-B ")
                rule.locator('[data-field="top_n"]').fill("8")
                rule.locator('[data-field="rank_tolerance"]').fill("1")
                rule.locator('[data-weight="price"]').fill("60")
                expect(rule.locator('[data-weight-share="price"]')).to_have_text("50%")
                rule.get_by_role("button", name="恢复默认").click()
                expect(rule.locator('[data-weight="price"]')).to_have_value("40")
                rule.locator('[data-weight="latency"]').fill("0")
                expect(rule.locator('.stable-rule-meta')).to_contain_text("前 8 名评分 · 允许下降 1 名 · 评分每 20 分钟 · 可用性每 3 分钟 · 排除 3 个关键字 · 必需模型 MODEL-B")
                # A collapsed rule with an invalid field opens itself instead of silently blocking the save.
                rule.locator('[data-field="top_n"]').fill("")
                rule.locator(".stable-rule-toggle").click()
                expect(rule.locator('.stable-rule-body')).to_be_hidden()
                page.locator('button[form="settings-form"]').click()
                expect(rule.locator('.stable-rule-body')).to_be_visible()
                expect(page.locator('#settings-dirty')).to_have_text("有未保存的更改")
                rule.locator('[data-field="top_n"]').fill("8")
                page.locator('button[form="settings-form"]').click()
                expect(page.locator('#settings-dirty')).to_have_text("已保存")
                saved = service.public_config()
                assert saved["providers_min_groups"] == 2, saved["providers_min_groups"]
                low = saved["stable_groups"][0]
                assert (low["enabled"], low["top_n"], low["score_minutes"], low["rank_tolerance"], low["retry_minutes"],
                        low["weights"]["price"], low["weights"]["latency"]) == (True, 8, 20, 1, 2, 40, 0), low
                assert low["exclude_keywords"] == ["Alpha", "测试", "公益"]
                assert low["require_models"] == ["MODEL-B"], low
                expect(rule.locator('[data-field="exclude_keywords"]')).to_have_value("Alpha, 测试, 公益")
                assert saved["sync_platform_limits"] == {"openai": 2}, saved["sync_platform_limits"]
                assert saved["price_sync_platforms"] == ["deepseek", "zhipu"], saved["price_sync_platforms"]
                page.screenshot(path=str(artifacts / "settings-selection.png"), full_page=True)
                sites.fake.provider_overrides[13] = {"group_models": [{"model": "model-a"}]}  # lacks the required model
                page.click('[data-page="overview"]')
                with page.expect_response(lambda response: response.url.endswith('/api/jobs/sync') and response.request.method == 'POST') as sync_response:
                    page.click('#sync-now')
                assert await_job(service, sync_response.value.json()['job_id'])["status"] == "success"
                expect(page.locator('#stat-active')).to_have_text('9', timeout=15000)
                expect(page.locator('#stat-inactive')).to_have_text('2', timeout=15000)
                card = page.locator('[data-key="low_cost:openai"]')
                expect(card).to_contain_text('Claude · 稳定专线')
                expect(card).to_contain_text('查看前 8 名候选评分')
                expect(card).to_contain_text('跌出前 2 名时更换')
                card.locator('summary').click()
                expect(card).to_contain_text('名称命中排除关键字')
                expect(card).to_contain_text('渠道缺少必需模型：MODEL-B')
                expect(card).to_contain_text('0.2 倍')
                expect(card.locator('.candidate-row.current .candidate-switch')).to_have_text('当前渠道')
                expect(card.locator('.candidate-row.current .candidate-switch')).to_be_disabled()
                expect(card.locator('.candidate-row.ineligible .candidate-switch').first).to_be_disabled()
                manual = card.locator('.candidate-row:not(.current) .candidate-switch:enabled').first
                chosen = int(manual.get_attribute('data-switch-upstream'))
                with page.expect_response(lambda response: response.url.endswith('/api/jobs/low-cost') and response.request.method == 'POST') as switched:
                    manual.click()
                result = await_job(service, switched.value.json()['job_id'])
                assert (result['status'], result['result']['upstream_id'], result['result']['decision']) == ('success', chosen, 'manual'), result
                expect(page.locator('#job-detail-content')).to_contain_text('已手动切换', timeout=15000)
                page.locator('#job-dialog [data-close]').click()
                expect(card).to_contain_text('后续仍按自动规则检测和切换')
                expect(card.locator(f'[data-switch-upstream="{chosen}"]')).to_be_disabled()
                card.screenshot(path=str(artifacts / 'manual-low-cost.png'))
                page.set_viewport_size({'width': 390, 'height': 844})
                assert page.evaluate('document.documentElement.scrollWidth <= innerWidth'), 'Manual switch mobile overflow'
                card.screenshot(path=str(artifacts / 'manual-low-cost-mobile.png'))
                page.set_viewport_size({'width': 1512, 'height': 1000})
                page.wait_for_timeout(4500)  # survives a poll that rebuilds the cards
                expect(card.locator('details')).to_have_attribute('open', '')
                card.get_by_role("button", name="立即检测").click()
                expect(page.locator('#job-dialog')).to_be_visible(timeout=15000)
                expect(page.locator('#job-detail-title')).to_have_text('最低价渠道检测 · OpenAI')
                expect(page.locator('#job-detail-content')).to_contain_text('保持当前渠道')
                page.locator('#job-dialog [data-close]').click()
                assert len(sites.fake.keys) == 10
                report = service.store.get("report")
                report["warnings"] = [{"upstream_id": 99, "warning": "HTTP 429 API_KEY_CREATE_RATE_LIMITED"}]
                service.store.put("report", report)
                expect(page.locator("#sync-notice")).to_contain_text("上游暂时限制新增 Key", timeout=10000)
                assert "[object Object]" not in page.locator("#sync-notice").inner_text()
                report["warnings"] = [{"upstream_id": 99, "warning": "HTTP 403 API_KEY_COUNT_EXCEEDED"}]
                report["pending"] = 2
                service.store.put("report", report)
                expect(page.locator("#sync-notice")).to_contain_text("Key 数量已达上限", timeout=10000)
                expect(page.locator("#sync-notice")).to_contain_text("已有 Key 和路由保留")
                page.locator(".model-button").first.click()
                expect(page.locator("#model-list")).to_contain_text("model-a")
                page.fill("#model-search", "nonexistent")
                expect(page.locator("#model-list")).to_contain_text("没有匹配模型")
                page.locator("#group-dialog [data-close]").click()
                page.fill("#group-search", "Alpha")
                expect(page.locator("#group-rows tr")).to_have_count(1)
                page.fill("#group-search", "")
                sites.fake.health = "failed"
                with page.expect_response(lambda response: response.url.endswith('/api/jobs/sync') and response.request.method == 'POST') as sync_response:
                    page.click("#sync-now")
                assert await_job(service, sync_response.value.json()['job_id'])["status"] == "success"
                expect(page.locator("#stat-inactive")).to_have_text("2", timeout=15000)
                expect(page.locator("#stat-active")).to_have_text("9")
                expect(card).to_contain_text("运行中")
                expect(card).to_contain_text("暂无可用渠道，保留现有路由并重试")
                sites.fake.health = "healthy"
                with page.expect_response(lambda response: response.url.endswith('/api/jobs/sync') and response.request.method == 'POST') as sync_response:
                    page.click("#sync-now")
                assert await_job(service, sync_response.value.json()['job_id'])["status"] == "success"
                expect(page.locator("#stat-active")).to_have_text("9", timeout=15000)
                assert len(sites.fake.keys) == 10
                page.click('[data-page="members"]')
                page.click("#refresh-users")
                expect(page.locator("#user-total")).to_have_text("3", timeout=15000)
                page.click("#open-batch")
                page.fill("#batch-text", "alice@example.com, Alice\nnew1@example.com, 新成员一\nnew2@example.com, 新成员二")
                page.fill("#batch-balance", "25")
                page.click("#batch-preview")
                expect(page.locator("#batch-preview-count")).to_have_text("3")
                page.screenshot(path=str(artifacts / "batch.png"), full_page=True)
                page.locator('#batch-form button[type="submit"]').click()
                expect(page.locator("#user-total")).to_have_text("5", timeout=15000)
                expect(page.locator("#job-dialog")).to_be_visible(timeout=15000)
                expect(page.locator("#job-detail-content")).to_contain_text("创建 2 位")
                with page.expect_download() as info:
                    page.locator("#job-dialog a[download]").click()
                info.value.save_as(str(artifacts / "test-members.csv"))
                page.locator("#job-dialog [data-close]").click()
                page.get_by_role("checkbox", name="选择 alice@example.com", exact=True).check()
                page.get_by_role("checkbox", name="选择 bob@example.com", exact=True).check()
                sites.fake.usage[3] = [
                    {"model": "gpt-5", "requests": 120, "total_tokens": 480000, "input_tokens": 300000, "output_tokens": 60000,
                     "cache_read_tokens": 120000, "cost": 9.6, "actual_cost": 8.4},
                    {"model": "deepseek-v3.2", "requests": 40, "total_tokens": 90000, "cost": 0.5, "actual_cost": 0.42},
                    {"model": "glm-4.6", "requests": 4, "total_tokens": 8000, "cost": 0.02, "actual_cost": 0.018},
                    {"model": "gemini-2.5-flash", "requests": 2, "total_tokens": 3000, "cost": 0.004, "actual_cost": 0.003}]
                page.fill("#quota-amount", "100")
                page.locator("#quota-enabled").check()
                page.locator('#quota-form button[type="submit"]').click()
                expect(page.locator("#quota-next")).not_to_have_text("尚未启用")
                assert sites.fake.users[2]["balance"] == 23
                page.click("#reset-now")
                expect(page.locator("#reset-review")).to_contain_text("2 位成员")
                expect(page.locator("#reset-review")).to_contain_text("当前 $ 23")
                page.locator("#confirm-dialog").screenshot(path=str(artifacts / "reset-confirm.png"))
                page.click("#confirm-reset")
                expect(page.locator("#confirm-dialog")).not_to_be_visible()
                expect(page.locator("#user-rows")).to_contain_text("$ 100", timeout=15000)
                assert sites.fake.users[0]["balance"] == 500
                history = page.locator("#reset-history")
                expect(history).to_contain_text("手动重置 · 2 位成员", timeout=15000)
                expect(history).to_contain_text("本期消费 $101.34")
                expect(history).to_contain_text("重置前剩余 $30.5")
                page.screenshot(path=str(artifacts / "members.png"), full_page=True)
                history.get_by_role("button", name="查看总结").first.click()
                summary = page.locator("#summary-dialog")
                expect(summary).to_be_visible()
                expect(summary.locator(".summary-metrics")).to_contain_text("$101.34")
                expect(summary.locator(".summary-metrics")).to_contain_text("$30.5")
                expect(summary.locator(".summary-section")).to_contain_text("claude-sonnet-4-5")
                rows = summary.locator("#summary-rows tr")
                expect(rows).to_have_count(2)
                expect(rows.first).to_contain_text("alice@example.com")
                expect(rows.nth(1)).to_contain_text("gpt-5 · 95%")
                expect(rows.nth(1)).to_contain_text("共 4 个")
                summary.screenshot(path=str(artifacts / "reset-summary.png"))
                summary.get_by_label("搜索成员或模型").fill("deepseek")
                expect(rows).to_have_count(1)
                expect(rows.first).to_contain_text("bob@example.com")
                with page.expect_download() as info:
                    summary.get_by_role("button", name="导出 CSV").click()
                csv_path = artifacts / "reset-summary.csv"
                info.value.save_as(str(csv_path))
                exported = csv_path.read_text(encoding="utf-8-sig").splitlines()
                assert exported[0].startswith("邮箱,姓名,角色,重置前余额,本期消费"), exported[0]
                assert len(exported) == 3 and exported[1].startswith("alice@example.com,Alice,员工,7.5,92.5"), exported
                summary.locator("[data-close]").click()
                expect(summary).not_to_be_visible()
                page.click('[data-page="logs"]')
                expect(page.locator("#log-rows")).to_contain_text("余额已重置", timeout=15000)
                page.locator("#job-list .job-row", has_text="余额重置").first.click()
                expect(page.locator("#job-detail-content")).to_contain_text("本期消费 $101.34")
                page.locator("#job-detail-content").get_by_role("button", name="查看用量总结").click()
                expect(summary).to_be_visible()
                expect(page.locator("#summary-title")).to_have_text("手动重置")
                summary.locator("[data-close]").click()
                page.locator("#job-dialog [data-close]").click()
                assert "test-password" not in page.locator("#log-rows").inner_text()
                page.select_option("#log-level", "ERROR")
                expect(page.locator("#log-rows")).to_contain_text("暂无匹配日志")
                page.select_option("#log-level", "")
                page.screenshot(path=str(artifacts / "logs.png"), full_page=True)
                page.click('[data-page="settings"]')
                page.click("#stable-add")
                page.locator('.strategy-choice:has([value="best_source"])').click()
                page.locator('#stable-platforms label:has([value="gemini"])').click()
                expect(page.locator("#stable-name")).to_have_value("最优源站 Gemini")
                page.click("#stable-confirm")
                best = page.locator('.stable-rule[data-strategy="best_source"][data-platform="gemini"]')
                expect(best.locator('.stable-rule-meta')).to_have_text("最优源站 · Gemini · 保持前 10 名 · 每 10 分钟检测")
                best.locator(".stable-rule-toggle").click()
                best.locator('[data-field="keep_top"]').fill("5")
                best.locator('[data-field="check_minutes"]').fill("15")
                page.locator('button[form="settings-form"]').click()
                expect(page.locator('#settings-dirty')).to_have_text("已保存")
                gemini = service.public_config()["stable_groups"][1]
                assert (gemini["platform"], gemini["enabled"], gemini["keep_top"], gemini["check_minutes"]) == ("gemini", True, 5, 15), gemini
                best.locator(".stable-rule-toggle").click()
                rule.locator(".stable-rule-toggle").click()
                expect(page.locator(".stable-rule-body:visible")).to_have_count(0)
                page.locator("#settings-stable").screenshot(path=str(artifacts / "settings-stable.png"))
                rule.locator(".stable-rule-toggle").click()
                page.locator("#settings-stable").screenshot(path=str(artifacts / "settings-stable-open.png"))
                page.click('[data-page="overview"]')
                card = page.locator('[data-key="best_source:gemini"]')
                card.get_by_role("button", name="立即检测").click()
                expect(page.locator('#job-dialog')).to_be_visible(timeout=15000)
                expect(page.locator('#job-detail-title')).to_have_text('最优源站检测 · Gemini')
                expect(page.locator('#job-detail-content')).to_contain_text('默认排序 #')
                page.locator('#job-dialog [data-close]').click()
                expect(card).to_contain_text('跌出前 5 名时更换')
                expect(card).to_contain_text('GPT · 团队标准')  # fixture names do not follow platforms; group 11 is Gemini
                card.locator('summary').click()
                manual = card.locator('.candidate-row:not(.current) .candidate-switch:enabled').first
                chosen = int(manual.get_attribute('data-switch-upstream'))
                with page.expect_response(lambda response: response.url.endswith('/api/jobs/best-source') and response.request.method == 'POST') as switched:
                    manual.click()
                result = await_job(service, switched.value.json()['job_id'])
                assert (result['status'], result['result']['upstream_id'], result['result']['decision']) == ('success', chosen, 'manual'), result
                expect(page.locator('#job-detail-content')).to_contain_text('已手动切换', timeout=15000)
                page.locator('#job-dialog [data-close]').click()
                expect(card.locator(f'[data-switch-upstream="{chosen}"]')).to_have_text('当前渠道')
                card.screenshot(path=str(artifacts / 'manual-best-source.png'))
                # No candidates keeps the route active and reports the deferred check clearly.
                existing_health = set(sites.fake.healthy_group_ids)
                sites.fake.healthy_group_ids = set()
                card.get_by_role("button", name="立即检测").click()
                expect(page.locator('#job-dialog')).to_be_visible(timeout=15000)
                expect(page.locator('#job-detail-content')).to_contain_text('暂无可用渠道，保留现有路由并重试')
                page.locator('#job-dialog [data-close]').click()
                expect(card).to_contain_text('运行中')
                sites.fake.healthy_group_ids = existing_health
                retained_group_id = service.store.get("best_source:gemini")["local_group_id"]
                # Removing a rule stops management and leaves its local route active.
                page.click('[data-page="settings"]')
                best.get_by_role("button", name="删除").click()
                page.locator('button[form="settings-form"]').click()
                expect(page.locator('#settings-dirty')).to_have_text("已保存")
                assert service.store.get("stable_retired") == []
                assert service.store.get("best_source:gemini_schedule") is None
                assert next(group for group in sites.fake.local_groups if group["id"] == retained_group_id)["status"] == "active"
                page.click('[data-page="overview"]')
                expect(page.locator('[data-key="best_source:gemini"]')).to_have_count(0)

                original_base = sites.base + "/up"
                original_profile = service.config().state_file
                group_ids = {group["id"] for group in sites.fake.local_groups}
                account_ids = {account["id"] for account in sites.fake.accounts}
                active_ids = {account["id"] for account in sites.fake.accounts
                              if account.get("status") == "active" or account.get("schedulable") is True}
                key_ids = {key["id"] for key in sites.fake.keys}
                sites.fake.users[1]["allowed_groups"] = [retained_group_id]

                def assert_forwarding_routes(base_url):
                    assert all(account["credentials"]["base_url"] == base_url
                               for account in sites.fake.accounts if account["id"] in active_ids)
                    assert {group["id"] for group in sites.fake.local_groups} == group_ids
                    assert {account["id"] for account in sites.fake.accounts} == account_ids
                    assert sites.fake.users[1]["allowed_groups"] == [retained_group_id]
                    assert {key["id"] for key in sites.fake.keys} == key_ids

                upstream_field = page.locator('[name="upstream_base"]')
                identity_field = page.locator('[name="upstream_identity_base"]')
                details = page.locator("#upstream-identity-details")
                domain_switch = page.locator("#upstream-domain-switch")
                same_site = domain_switch.locator('[value="same_site"]')
                new_site = domain_switch.locator('[value="new_site"]')
                toasts = page.locator("#toasts")
                save = page.locator('button[form="settings-form"]')
                page.click('[data-page="settings"]')
                expect(domain_switch).to_be_hidden()
                upstream_field.fill(sites.base + "/up-v2")
                expect(domain_switch).to_be_visible()
                expect(same_site).to_be_checked()
                new_site.check()
                email = page.locator('[name="upstream_email"]')
                saved_email = email.input_value()
                email.fill("other@example.com")
                expect(domain_switch).to_be_hidden()
                email.fill(saved_email)
                expect(domain_switch).to_be_visible()
                expect(new_site).to_be_checked()
                same_site.check()
                expect(page.locator("#settings-version-notice")).to_be_hidden()
                page.set_viewport_size({"width": 390, "height": 844})
                page.emulate_media(color_scheme="dark")
                assert page.evaluate("document.documentElement.scrollWidth <= innerWidth"), "Domain switch mobile overflow"
                selected_mode_help = domain_switch.locator("label:has(input:checked) small")
                assert_text_contrast(selected_mode_help, "label")
                page.set_viewport_size({"width": 1512, "height": 1000})
                page.emulate_media(color_scheme="light")
                assert_text_contrast(selected_mode_help, "label")

                details.locator("summary").click()
                manual_identity = sites.base + "/previous"
                identity_field.fill(manual_identity)
                page.route("**/api/jobs/connect", lambda route: route.fulfill(status=400, json={"error": "连接测试暂不可用"}))
                with page.expect_response(lambda response: response.url.endswith("/api/jobs/connect")) as tested:
                    page.click('[data-test="upstream"]')
                page.unroute("**/api/jobs/connect")
                test_settings = tested.value.request.post_data_json["settings"]
                assert test_settings["upstream_base"] == sites.base + "/up-v2"
                assert "upstream_identity_base" not in test_settings
                expect(page.locator("#test-upstream-result")).to_have_text("连接测试暂不可用")

                page.route("**/api/config", lambda route: route.fulfill(status=400, json={"error": "测试中止保存"}))
                with page.expect_response(lambda response: response.url.endswith("/api/config") and response.request.method == "PUT") as manual:
                    save.click()
                page.unroute("**/api/config")
                assert manual.value.request.post_data_json["upstream_identity_base"] == manual_identity
                assert "upstream_site_mode" not in manual.value.request.post_data_json
                expect(toasts).to_contain_text("测试中止保存")
                expect(page.locator("#settings-dirty")).to_have_text("有未保存的更改")
                identity_field.fill("")

                page.route("**/api/groups", lambda route: route.fulfill(status=503, json={"error": "分组列表暂不可用"}))
                with page.expect_response(lambda response: response.url.endswith('/api/config') and response.request.method == 'PUT') as migrated:
                    save.click()
                assert migrated.value.ok, migrated.value.text()
                assert migrated.value.request.post_data_json["upstream_site_mode"] == "same_site"
                assert "upstream_identity_base" not in migrated.value.request.post_data_json
                expect(toasts).to_contain_text("配置已保存，但刷新工作台失败：分组列表暂不可用")
                page.unroute("**/api/groups")
                expect(page.locator("#settings-dirty")).to_have_text("已保存")
                expect(upstream_field).to_have_value(sites.base + "/up-v2")
                expect(identity_field).to_have_value(original_base)
                expect(page.locator("#upstream-identity-note")).to_contain_text(original_base)
                expect(domain_switch).to_be_hidden()
                assert service.config().state_file == original_profile
                page.click('[data-page="overview"]')
                with page.expect_response(lambda response: response.url.endswith('/api/jobs/sync') and response.request.method == 'POST') as sync_response:
                    page.click("#sync-now")
                migration = await_job(service, sync_response.value.json()['job_id'])
                assert migration["status"] == "success", migration
                assert migration["result"]["endpoints_updated"] == len(active_ids), migration["result"]
                expect(page.locator("#activity-list")).to_contain_text(f"更新 {len(active_ids)} 个账号上游地址")
                assert_forwarding_routes(sites.base + "/up-v2")

                # Simulate a domain change saved under a separate profile before recovery.
                page.click('[data-page="settings"]')
                upstream_field.fill(sites.base + "/up-v3")
                expect(same_site).to_be_checked()
                new_site.check()
                identity_field.fill(manual_identity)
                with page.expect_response(lambda response: response.url.endswith("/api/config") and response.request.method == "PUT") as rejected:
                    save.click()
                assert rejected.value.status == 400
                assert rejected.value.request.post_data_json["upstream_site_mode"] == "new_site"
                assert rejected.value.request.post_data_json["upstream_identity_base"] == manual_identity
                expect(toasts).to_contain_text("切换到全新上游站点时不能同时指定原站点地址")
                expect(new_site).to_be_checked()
                identity_field.fill(original_base)
                save.click()
                expect(page.locator("#settings-dirty")).to_have_text("已保存")
                assert service.config().state_file != original_profile
                expect(details).to_have_attribute("open", "")
                expect(details.get_by_role("button", name="立即沿用")).to_be_visible()
                expect(details.locator("#upstream-identity-candidates")).to_contain_text(original_base)
                page.click('[data-page="overview"]')
                identity_notice = page.locator("#identity-notice")
                expect(identity_notice).to_contain_text(original_base)
                expect(identity_notice).to_contain_text("409 GROUP_EXISTS")
                expect(identity_notice).to_contain_text("个优选分组")
                page.set_viewport_size({"width": 390, "height": 844})
                notice_text = identity_notice.locator("p").last
                assert_text_contrast(notice_text, "#identity-notice")
                assert page.evaluate("document.documentElement.scrollWidth <= innerWidth"), "Recovery notice mobile overflow"
                page.emulate_media(color_scheme="dark")
                assert_text_contrast(notice_text, "#identity-notice")
                assert page.evaluate("document.documentElement.scrollWidth <= innerWidth"), "Recovery notice dark mobile overflow"
                page.click('[data-page="settings"]')
                assert page.evaluate("document.documentElement.scrollWidth <= innerWidth"), "Recovery options mobile overflow"
                email.fill("unsaved@example.com")
                page.click('[data-page="overview"]')
                adopt = identity_notice.get_by_role("button", name="沿用原站点身份")
                writes = []

                def record_config_write(request):
                    if request.method == "PUT" and request.url.endswith("/api/config"):
                        writes.append(request.post_data_json)

                page.on("request", record_config_write)
                adopt.click()
                expect(toasts).to_contain_text("连接配置有未保存的更改，请先保存或放弃更改后再沿用原站点身份")
                assert not writes
                page.remove_listener("request", record_config_write)
                assert service.config().state_file != original_profile
                page.click('[data-page="settings"]')
                expect(email).to_have_value("unsaved@example.com")
                page.locator("#settings-discard").click()
                expect(email).to_have_value(saved_email)
                page.click('[data-page="overview"]')
                expected_revision = service._config_revision()
                with page.expect_response(lambda response: response.url.endswith('/api/config') and response.request.method == 'PUT') as recovered:
                    adopt.click()
                assert recovered.value.ok, recovered.value.text()
                assert recovered.value.request.post_data_json == {
                    "upstream_identity_base": original_base,
                    "expected_config": {
                        "upstream_base": sites.base + "/up-v3",
                        "upstream_email": saved_email,
                        "target_base": sites.base + "/down",
                        "revision": expected_revision,
                    },
                }
                expect(identity_notice).to_be_hidden()
                assert service.config().state_file == original_profile
                with page.expect_response(lambda response: response.url.endswith('/api/jobs/sync') and response.request.method == 'POST') as sync_response:
                    page.click("#sync-now")
                recovery = await_job(service, sync_response.value.json()['job_id'])
                assert recovery["status"] == "success", recovery
                assert_forwarding_routes(sites.base + "/up-v3")
                page.set_viewport_size({"width": 1512, "height": 1000})
                page.emulate_media(color_scheme="light")

                # Switching local Sub2API address (e.g. domain -> LAN URL) keeps target identity & keys by default,
                # and splitting under new_site surfaces the one-click target identity recovery banner.
                page.click('[data-page="settings"]')
                target_field = page.locator('[name="target_base"]')
                original_target_base = target_field.input_value()
                target_same_site = page.locator('[data-target-site-mode][value="same_site"]')
                target_new_site = page.locator('[data-target-site-mode][value="new_site"]')
                target_field.fill(sites.base + "/down-lan")
                expect(target_same_site).to_be_visible()
                expect(target_same_site).to_be_checked()
                with page.expect_response(lambda response: response.url.endswith("/api/config") and response.request.method == "PUT") as target_migrated:
                    save.click()
                assert target_migrated.value.ok, target_migrated.value.text()
                assert target_migrated.value.request.post_data_json["target_site_mode"] == "same_site"
                expect(page.locator("#settings-dirty")).to_have_text("已保存")
                assert service.config().state_file == original_profile
                expect(page.locator("#target-identity-note")).to_contain_text(original_target_base)

                target_field.fill(sites.base + "/down-lan2")
                target_new_site.check()
                save.click()
                expect(page.locator("#settings-dirty")).to_have_text("已保存")
                assert service.config().state_file != original_profile
                page.click('[data-page="overview"]')
                target_notice = page.locator("#target-identity-notice")
                expect(target_notice).to_be_visible()
                expect(target_notice).to_contain_text(original_target_base)
                expect(target_notice).to_contain_text("个上游 Key")
                page.set_viewport_size({"width": 390, "height": 844})
                assert_text_contrast(target_notice.locator("p").last, "#target-identity-notice")
                assert page.evaluate("document.documentElement.scrollWidth <= innerWidth"), "Target recovery mobile overflow"
                page.emulate_media(color_scheme="dark")
                assert_text_contrast(target_notice.locator("p").last, "#target-identity-notice")
                page.emulate_media(color_scheme="light")
                page.set_viewport_size({"width": 1512, "height": 1000})
                with page.expect_response(lambda response: response.url.endswith("/api/config") and response.request.method == "PUT") as target_recovered:
                    page.click("#target-identity-adopt")
                assert target_recovered.value.ok, target_recovered.value.text()
                expect(target_notice).to_be_hidden()
                assert service.config().state_file == original_profile
                # Restore target_base back to /down for downstream smoke assertions.
                page.click('[data-page="settings"]')
                target_field.fill(original_target_base)
                save.click()
                expect(page.locator("#settings-dirty")).to_have_text("已保存")
                assert service.config().state_file == original_profile
                assert service.public_config()["target_identity_base"] == ""
                page.click('[data-page="overview"]')

                # Saving non-live settings while a job is running opens the stop-all-tasks confirmation modal.
                original_handle = sites.fake.handle
                entered_held_get = threading.Event()
                release_held_get = threading.Event()

                def hold_sync_get(method, raw_path, headers, body):
                    if method == "GET" and raw_path.startswith("/up-v3/api/v1/groups/available"):
                        entered_held_get.set()
                        release_held_get.wait(20)
                    return original_handle(method, raw_path, headers, body)

                sites.fake.handle = hold_sync_get
                try:
                    held_job_id = service.submit("sync")
                    assert entered_held_get.wait(5), "Held sync job did not reach GET /groups/available"
                    queued_job_id = service.submit("refresh_users")
                    page.click('[data-page="settings"]')
                    prefix_field = page.locator('[name="prefix"]')
                    previous_prefix = prefix_field.input_value()
                    prefix_field.fill("stop-save-")
                    save.click()
                    stop_dialog = page.locator("#stop-jobs-dialog")
                    expect(stop_dialog).to_be_visible()
                    expect(stop_dialog.locator("#stop-jobs-list")).to_contain_text("同步可用分组")
                    expect(stop_dialog.locator("#stop-jobs-list")).to_contain_text("读取上游分组与专属倍率")
                    expect(stop_dialog.locator("#stop-jobs-list")).to_contain_text("执行中")
                    expect(stop_dialog.locator("#stop-jobs-list")).to_contain_text("刷新成员")
                    expect(stop_dialog.locator("#stop-jobs-list")).to_contain_text("排队中")
                    page.set_viewport_size({"width": 390, "height": 844})
                    assert page.evaluate("document.documentElement.scrollWidth <= innerWidth"), "Stop dialog mobile overflow"
                    assert_text_contrast(stop_dialog.locator(".stop-job-copy strong").first, ".stop-job-row")
                    page.emulate_media(color_scheme="dark")
                    assert_text_contrast(stop_dialog.locator(".stop-job-copy strong").first, ".stop-job-row")
                    page.emulate_media(color_scheme="light")
                    page.set_viewport_size({"width": 1512, "height": 1000})
                    stop_dialog.get_by_role("button", name="等待任务完成").click()
                    expect(stop_dialog).to_be_hidden()
                    expect(page.locator("#settings-dirty")).to_have_text("有未保存的更改")
                    assert service.job(held_job_id)["status"] == "running"
                    assert service.job(queued_job_id)["status"] == "queued"
                    save.click()
                    expect(stop_dialog).to_be_visible()
                    with page.expect_response(lambda response: response.url.endswith("/api/config") and response.request.method == "PUT") as stop_saved:
                        page.click("#confirm-stop-save")
                    assert stop_saved.value.ok, stop_saved.value.text()
                    assert stop_saved.value.request.post_data_json["stop_running_jobs"] is True
                    expect(stop_dialog).to_be_hidden()
                    expect(page.locator("#settings-dirty")).to_have_text("已保存")
                    expect(toasts).to_contain_text("连接与同步设置已保存")
                    assert service.job(held_job_id)["status"] == "interrupted"
                    assert service.job(queued_job_id)["status"] == "interrupted"
                    assert service.public_config()["prefix"] == "stop-save-"
                    service.save_config({"prefix": previous_prefix})
                finally:
                    release_held_get.set()
                    sites.fake.handle = original_handle
                page.click('[data-page="overview"]')

                service.save_config({"sync_enabled": True})
                page.wait_for_timeout(4500)
                page.locator("#toasts").evaluate("node => node.replaceChildren()")
                page.screenshot(path=str(artifacts / "overview.png"), full_page=True)
                page.set_viewport_size({"width": 390, "height": 844})
                expect(page.locator("#sync-now")).to_be_visible()
                assert page.evaluate("document.documentElement.scrollWidth <= innerWidth"), "Mobile overflow"
                page.screenshot(path=str(artifacts / "mobile.png"), full_page=True)
                page.click('[data-page="members"]')
                assert page.evaluate("document.documentElement.scrollWidth <= innerWidth"), "Members overflow"
                page.screenshot(path=str(artifacts / "mobile-members.png"), full_page=True)
                page.click('[data-page="settings"]')
                assert page.evaluate("document.documentElement.scrollWidth <= innerWidth"), "Settings overflow"
                expect(page.locator('[data-platform-limit="openai"]')).to_have_value('2')
                expect(page.locator('[name="providers_min_groups"]')).to_have_value('2')
                page.screenshot(path=str(artifacts / "mobile-settings.png"), full_page=True)
                page.set_viewport_size({"width": 1512, "height": 1000})
                page.click("#logout")
                expect(page.locator("#auth-title")).to_have_text("欢迎回来")
                page.fill("#auth-password", "browser-test-password")
                page.click(".auth-submit")
                expect(page.locator("#workspace")).to_be_visible()
                browser.close()
        finally:
            server.should_exit = True; thread.join(timeout=10); service.close(); sites.close()
        assert not errors, errors
        print(json.dumps({"browser": "Chrome", "result": "passed", "screenshots": str(artifacts),
                          "flows": ["setup/login/logout", "connection tests", "preview/sync", "key retention/recovery", "upstream migration/recovery",
                                    "stop tasks to save", "manual candidate switching", "model search", "batch create/download", "monthly rule", "selected balance reset", "logs", "mobile"]}, ensure_ascii=False))


if __name__ == "__main__": main()
