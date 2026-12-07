"""Browser self-test of the operator page (Playwright, headless)."""

import os
import sys

from playwright.sync_api import sync_playwright

BASE = os.environ.get("DRILL_BASE", "http://127.0.0.1:8099")


def main():
    failures = []

    def check(cond, label):
        print(("  PASS  " if cond else "  FAIL  ") + label)
        if not cond:
            failures.append(label)

    with sync_playwright() as p:
        browser = p.chromium.launch()
        page = browser.new_page()
        errors = []
        page.on("pageerror", lambda exc: errors.append(str(exc)))
        page.goto(BASE, wait_until="domcontentloaded")
        page.wait_for_timeout(500)

        # Reset + configure via the real form.
        page.click("#btn-reset")
        page.wait_for_timeout(900)   # reset reloads the page
        page.fill("#countdown", "8")
        page.fill("#reserve", "3")
        page.fill("#delay-collector_a", "600")
        page.fill("#delay-collector_b", "600")
        page.click("#btn-configure")
        page.wait_for_timeout(300)
        check("8s" in page.inner_text("#countdown-value") or
              "距离断电" in page.inner_text("#countdown-label"),
              "参数应用后倒计时仍是待命")

        page.click("#btn-alarm")
        page.wait_for_timeout(600)
        check(page.inner_text("#status-badge") == "告警倒计时",
              "触发告警后状态为告警倒计时")

        # Stop path A then try to re-send a reading -> refused.
        page.click('#card-collector_a .stop-btn')
        page.wait_for_timeout(600)
        badge_a = page.inner_text("#state-collector_a")
        check(badge_a in ("排空中", "已停收"), f"A 停收后状态为 {badge_a}")
        check(page.inner_text('#card-collector_a .stop-time') != "--",
              "A 停收时刻已显示")

        page.fill('#card-collector_a .push-value', "26")
        page.click('#card-collector_a .push-btn')
        page.wait_for_timeout(400)
        log_text = page.inner_text("#log")
        check("拒收新读数" in log_text, "A 停收后试送被拒收")

        # B still accepting.
        page.fill('#card-collector_b .push-value', "24")
        page.click('#card-collector_b .push-btn')
        page.wait_for_timeout(500)
        check("已受理" in page.inner_text("#log") or
              "已落库" in page.inner_text("#log"), "B 停收前仍可试送")

        # Cancel an in-flight write on B.
        page.click('#card-collector_b .cancel-btn')
        page.wait_for_timeout(400)
        check("已取消写入" in page.inner_text("#log") or
              "没有可取消" in page.inner_text("#log"), "B 取消在途写入有反馈")

        # Stop B and wait for drain.
        page.click('#card-collector_b .stop-btn')
        page.wait_for_timeout(1200)
        check(page.inner_text("#state-collector_b") == "已停收", "B 排空后显示已停收")

        # 确认关库 becomes enabled once both are stopped.
        check(page.is_enabled("#btn-close"), "两路停收后确认关库按钮可用")
        page.click("#btn-close")
        page.wait_for_timeout(800)
        check(page.inner_text("#status-badge") == "已关库", "关库成功")
        banner = page.inner_text("#close-banner")
        check("停机成功" in banner, "页面显示停机成功横幅")

        # Lists are populated and disjoint.
        committed_a = page.inner_text('#card-collector_a .committed-list')
        resend_a = page.inner_text('#card-collector_a .resend-list')
        check(committed_a != "暂无" or resend_a != "暂无",
              "A 的已落库/需补传列表已填充")
        ids_a_committed = set(committed_a.split()) if committed_a != "暂无" else set()
        ids_a_resend = set(resend_a.split()) if resend_a != "暂无" else set()
        check(ids_a_committed.isdisjoint(ids_a_resend),
              "A 的已落库与需补传不重叠")
        check("SQLite 已落库" in page.inner_text("#sqlite-count"),
              "页面统计 SQLite 落库条数")

        check(not errors, f"无前端 JS 异常 ({errors})")

        # A second run must fail: too little time left.
        page.click("#btn-reset")
        page.wait_for_timeout(900)   # reset reloads the page
        page.fill("#countdown", "5")
        page.fill("#reserve", "2")
        page.fill("#delay-collector_a", "4000")
        page.fill("#delay-collector_b", "4000")
        page.click("#btn-configure")
        page.wait_for_timeout(200)
        page.click("#btn-alarm")
        page.wait_for_timeout(400)
        page.click('#card-collector_a .stop-btn')
        page.wait_for_timeout(100)
        page.click('#card-collector_b .stop-btn')
        page.wait_for_timeout(5200)
        check(page.inner_text("#status-badge") == "停机失败", "来不及关库时报停机失败")
        check("停机失败" in page.inner_text("#close-banner"), "失败横幅显示原因")
        page.screenshot(path="/tmp/drill-failed.png", full_page=True)
        page.click("#btn-reset")
        page.wait_for_timeout(900)   # reset reloads the page
        page.fill("#countdown", "8")
        page.fill("#reserve", "3")
        page.fill("#delay-collector_a", "600")
        page.fill("#delay-collector_b", "600")
        page.click("#btn-configure")
        page.click("#btn-alarm")
        page.wait_for_timeout(700)
        page.click('#card-collector_a .stop-btn')
        page.wait_for_timeout(200)
        page.click('#card-collector_b .stop-btn')
        page.wait_for_timeout(1500)
        page.click("#btn-close")
        page.wait_for_timeout(500)
        page.screenshot(path="/tmp/drill-success.png", full_page=True)

        browser.close()

    print("\nRESULT:", "ALL CHECKS PASSED" if not failures else f"FAILED: {failures}")
    return 0 if not failures else 1


if __name__ == "__main__":
    sys.exit(main())
