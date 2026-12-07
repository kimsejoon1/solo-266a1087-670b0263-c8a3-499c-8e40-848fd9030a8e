"""End-to-end check of the lane scheduler through the real HTTP API.

Scenario (same endpoints the operator page calls):

1. 快慢两路交错: A 延时 4000ms、B 延时 200ms。B 的读数必须在 A 的长延时
   尚未结束时先落库, 且每笔仍经过本路设定的延时。
2. 取消后的继续入库: 取消 A 的在途写入后再试送一笔 A 读数; 被取消的
   读数留在补传清单、迟到写入不落库, 新读数不等被取消那笔的剩余延时。
3. 停收排空: 在 A 仍有延时未到的在途写入时停收, 排空必须等它落库后
   才确认, 两路排空后按原条件关库成功。

需要先启动服务:  python3 app.py   (PORT 默认 8080; 用 DRILL_BASE 指向)
运行:            DRILL_BASE=http://127.0.0.1:8099 python3 tests/e2e_lanes.py
"""

import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from e2e_api import call  # noqa: E402  (same-dir helper)

BASE = os.environ.get("DRILL_BASE", "http://127.0.0.1:8099")


def collector(snap, name):
    return next(c for c in snap["collectors"] if c["name"] == name)


def wait_until(predicate, timeout, what):
    end = time.time() + timeout
    while time.time() < end:
        snap = predicate()
        if snap is not None:
            return snap
        time.sleep(0.05)
    raise AssertionError(f"timeout waiting for: {what}")


def main():
    code, _ = call("/api/reset", {}, "POST")
    assert code == 200

    # 从网页同款接口设置延时: A 慢 (4s), B 快 (0.2s)。
    code, snap = call("/api/configure", {
        "countdown_s": 30,
        "close_reserve_s": 3,
        "delays": {"collector_a": 4000, "collector_b": 200},
    }, "POST")
    assert code == 200, snap

    _, snap = call("/api/alarm", {}, "POST")
    assert snap["state"] == "alarmed"
    t0 = time.time()
    time.sleep(0.6)

    # ---- 1. 快慢两路交错 -------------------------------------------------
    _, res = call("/api/push/collector_a", {"value": 31.0}, "POST")
    a_manual1 = res["reading"]["id"]
    _, res = call("/api/push/collector_b", {"value": 32.0}, "POST")
    b_manual1 = res["reading"]["id"]
    _, res = call("/api/push/collector_b", {"value": 33.0}, "POST")
    b_manual2 = res["reading"]["id"]

    def b_committed():
        _, snap = call("/api/state")
        b = collector(snap, "collector_b")
        if b_manual1 in b["committed"] and b_manual2 in b["committed"]:
            return snap
        return None

    snap = wait_until(b_committed, 2.0, "B 的两笔试送在 2s 内落库")
    fast_done_at = time.time() - t0
    a = collector(snap, "collector_a")
    assert a_manual1 in a["in_flight"], \
        f"A 的长延时读数应仍在在途, 实际: {a}"
    assert fast_done_at < 3.0, f"B 落库耗时 {fast_done_at:.2f}s, 像是被 A 堵住"
    print(f"1. 快慢交错 OK: B 两笔 {fast_done_at:.2f}s 内落库, "
          f"A({a_manual1}) 仍在在途")

    # ---- 2. 取消后的继续入库 ---------------------------------------------
    _, res = call("/api/cancel/collector_a", {}, "POST")
    cancelled = res["cancelled"]
    assert a_manual1 in cancelled, res
    _, res = call("/api/push/collector_a", {"value": 34.0}, "POST")
    a_manual2 = res["reading"]["id"]
    t_push2 = time.time()

    # 在 A 仍有在途写入 (a_manual2, 延时未到) 时停收两路。
    _, snap = call("/api/stop/collector_a", {}, "POST")
    _, snap = call("/api/stop/collector_b", {}, "POST")

    # ---- 3. 停收排空 ------------------------------------------------------
    def drained():
        _, snap = call("/api/state")
        return snap if snap["both_stopped"] else None

    snap = wait_until(drained, 12.0, "两路排空确认")
    a = collector(snap, "collector_a")
    drain_s = a["drain_confirmed_at"] - a["stopped_at"]
    # 排空必须等到 a_manual2 的 4s 延时结束 (~3s+), 但不会被被取消的
    # a_manual1 再拖一轮 (旧实现要等 ~8s)。
    assert 2.0 <= drain_s <= 6.5, f"A 排空耗时异常: {drain_s:.2f}s"
    commit_lag = time.time() - t_push2
    assert a_manual2 in a["committed"], a
    assert commit_lag < 6.5, f"取消后 A 新读数落库耗时 {commit_lag:.2f}s"
    for c in snap["collectors"]:
        assert c["in_flight"] == [], c
        assert set(c["cancelled"]) <= set(c["needs_resend"]), c
    print(f"2. 取消后继续入库 OK: 取消 {cancelled}; "
          f"{a_manual2} 在试送后 {commit_lag:.2f}s 落库")
    print(f"3. 停收排空 OK: A 排空等待 {drain_s:.2f}s (含 4s 延时), 两路均已停收")

    # ---- 关库 + 最终一致性 ------------------------------------------------
    _, snap = call("/api/close", {}, "POST")
    assert snap["state"] == "closed", snap.get("failure_reason")

    _, rows = call("/api/readings")
    committed_ids = [r["reading_id"] for r in rows["committed"]]
    for cid in cancelled:
        assert cid not in committed_ids, f"被取消的 {cid} 落库了"
    a = collector(rows["snapshot"], "collector_a")
    b = collector(rows["snapshot"], "collector_b")
    assert set(cancelled) <= set(a["needs_resend"])
    assert set(a["committed"]) | set(a["needs_resend"]) >= {a_manual1, a_manual2}
    # 同一路在 SQLite 中的落库顺序 == 受理顺序。
    b_in_db = [rid for rid in committed_ids if rid.startswith("R-B-")]
    assert b_in_db == sorted(b_in_db), f"B 落库顺序乱序: {b_in_db}"
    a_in_db = [rid for rid in committed_ids if rid.startswith("R-A-")]
    assert a_in_db == sorted(a_in_db), f"A 落库顺序乱序: {a_in_db}"
    assert set(a["committed"]) <= set(committed_ids)
    assert set(b["committed"]) <= set(committed_ids)
    print(f"4. 关库一致 OK: state=closed, SQLite 共 {len(committed_ids)} 行, "
          f"补传清单 {a['needs_resend']}")
    print("LANE FLOW OK")


if __name__ == "__main__":
    main()
