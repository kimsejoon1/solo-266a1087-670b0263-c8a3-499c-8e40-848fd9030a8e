"""Deterministic tests for the drill engine (no Flask, no browser)."""

import os
import sys
import tempfile
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import drill  # noqa: E402


class Base(unittest.TestCase):
    delay_ms = 250

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = os.path.join(self.tmp.name, "readings.db")
        self.worker = drill.IngestWorker(self.db)
        self.a = drill.Collector("collector_a", delay_ms=self.delay_ms)
        self.b = drill.Collector("collector_b", delay_ms=self.delay_ms)
        self.a.bind(self.worker)
        self.b.bind(self.worker)
        # A direct unit test starts with the paths already open, as if
        # the alarm had been raised; drill tests go through the alarm.
        self.a.state = drill.COLLECTING
        self.b.state = drill.COLLECTING
        self.d = drill.Drill(
            self.worker, {self.a.name: self.a, self.b.name: self.b}
        )
        self.d.configure(10, 3, {
            "collector_a": self.delay_ms, "collector_b": self.delay_ms,
        })

    def tearDown(self):
        try:
            self.worker.close()
        finally:
            self.tmp.cleanup()

    def wait_for(self, predicate, timeout=8.0):
        end = time.time() + timeout
        while time.time() < end:
            if predicate():
                return True
            time.sleep(0.02)
        return False


class TestIngestWorker(Base):
    def test_reading_commits_once(self):
        r = self.a.push_reading(25.0)
        self.assertTrue(self.wait_for(lambda: self.worker.status_of(r["id"]) == drill.COMMITTED))
        self.assertEqual(self.worker.status_of(r["id"]), drill.COMMITTED)
        self.assertEqual(len(self.worker.committed_rows()), 1)

    def test_cancelled_write_never_commits(self):
        """The race the drill exists for: cancel mid-flight, write continues."""
        r = self.a.push_reading(25.0)
        # The 250 ms simulated write delay is in flight now.
        cancelled = self.worker.cancel(r["id"])
        self.assertTrue(cancelled)
        # Let the (cancelled) write finish executing.
        time.sleep(0.5)
        self.assertEqual(self.worker.status_of(r["id"]), drill.CANCELLED)
        self.assertEqual(self.worker.committed_rows(), [])
        # Duplicate cancel is refused, not a second success.
        self.assertFalse(self.worker.cancel(r["id"]))

    def test_cancel_after_commit_reports_failure(self):
        r = self.a.push_reading(25.0)
        self.assertTrue(self.wait_for(lambda: self.worker.status_of(r["id"]) == drill.COMMITTED))
        self.assertFalse(self.worker.cancel(r["id"]))
        self.assertEqual(len(self.worker.committed_rows()), 1)

    def test_committed_rows_survive_close(self):
        r = self.a.push_reading(25.0)
        self.assertTrue(self.wait_for(lambda: self.worker.status_of(r["id"]) == drill.COMMITTED))
        self.worker.close()
        self.assertEqual(len(self.worker.committed_rows()), 1)

    def test_flush_waits_for_delay(self):
        r = self.a.push_reading(25.0)
        self.worker.flush()
        self.assertEqual(self.worker.status_of(r["id"]), drill.COMMITTED)


class TestCollector(Base):
    def test_stop_refuses_new_readings(self):
        self.a.stop()
        self.a.drain()
        rejected = self.a.push_reading(99.0)
        self.assertEqual(rejected["status"], drill.REJECTED)
        self.assertIsNone(rejected["id"])
        self.assertEqual(self.a.state, drill.STOPPED)

    def test_other_path_keeps_collecting(self):
        self.a.stop()
        self.a.drain()
        r = self.b.push_reading(30.0)
        self.assertTrue(self.wait_for(lambda: self.worker.status_of(r["id"]) == drill.COMMITTED))

    def test_stop_timestamp_recorded(self):
        self.d.trigger_alarm()
        self.wait_for(lambda: len(self.a.history) >= 1)
        before = time.time()
        self.d.stop_collector("collector_a")
        after = time.time()
        self.assertIsNotNone(self.a.stopped_at)
        self.assertTrue(before <= self.a.stopped_at <= after)

    def test_drain_settles_inflight_writes(self):
        self.d.trigger_alarm()
        self.wait_for(lambda: len(self.a.history) >= 1)
        self.d.stop_collector("collector_a")
        self.assertTrue(self.wait_for(lambda: self.a.state == drill.STOPPED))
        # Nothing may be left pending when a drain is confirmed.
        self.assertEqual(self.a.uncommitted_ids(), [])
        self.assertGreaterEqual(len(self.a.committed_ids()), 1)

    def test_cancel_marks_for_resend(self):
        r = self.a.push_reading(21.0)
        cancelled = self.a.cancel_uncommitted()
        self.assertIn(r["id"], cancelled)
        self.assertIn(r["id"], self.a.to_dict()["needs_resend"])
        self.assertNotIn(r["id"], self.a.to_dict()["committed"])
        time.sleep(0.4)
        self.assertEqual(self.worker.committed_rows(), [])

    def test_committed_and_resend_are_disjoint(self):
        self.d.trigger_alarm()
        self.wait_for(lambda: len(self.a.history) >= 2)
        self.d.stop_collector("collector_a")
        self.assertTrue(self.wait_for(lambda: self.a.state == drill.STOPPED))
        info = self.a.to_dict()
        self.assertEqual(
            set(info["committed"]) & set(info["needs_resend"]), set()
        )
        self.assertEqual(
            set(info["committed"]) | set(info["needs_resend"]),
            set(self.a.history),
        )


class TestLaneScheduling(Base):
    """The optimized ingest path: per-path lanes behind the single writer."""

    def test_fast_path_commits_while_slow_path_waits(self):
        """快慢两路交错: B 的短延时读数不必排在 A 的长延时后面。"""
        self.d.configure(10, 3, {"collector_a": 2000, "collector_b": 150})
        ra = self.a.push_reading(21.0)          # A: due in 2s
        time.sleep(0.05)
        rb1 = self.b.push_reading(22.0)         # B: due in 150ms
        rb2 = self.b.push_reading(23.0)
        # B 的两笔在 1s 内落库 —— 若仍共用串行队列, 它们要等 A 的 2s。
        self.assertTrue(self.wait_for(
            lambda: self.worker.status_of(rb1["id"]) == drill.COMMITTED,
            timeout=1.0))
        self.assertTrue(self.wait_for(
            lambda: self.worker.status_of(rb2["id"]) == drill.COMMITTED,
            timeout=1.0))
        # 此刻 A 的读数仍在等自己的延时, 未被跳过。
        self.assertEqual(self.worker.status_of(ra["id"]), drill.PENDING)
        # A 到期后正常落库, 且提交顺序是 B 在前 A 在后。
        self.assertTrue(self.wait_for(
            lambda: self.worker.status_of(ra["id"]) == drill.COMMITTED,
            timeout=3.0))
        order = [r["reading_id"] for r in self.worker.committed_rows()]
        self.assertLess(order.index(rb1["id"]), order.index(ra["id"]))
        self.assertLess(order.index(rb2["id"]), order.index(ra["id"]))

    def test_same_path_commits_in_acceptance_order(self):
        """同一路未取消的读数按受理顺序落库。"""
        self.d.configure(10, 3, {"collector_a": 200, "collector_b": 200})
        ids = [self.a.push_reading(20.0 + i)["id"] for i in range(3)]
        self.assertTrue(self.wait_for(
            lambda: all(self.worker.status_of(r) == drill.COMMITTED
                        for r in ids),
            timeout=4))
        order = [r["reading_id"] for r in self.worker.committed_rows()
                 if r["collector"] == "collector_a"]
        self.assertEqual(order, ids)

    def test_cancelled_reading_stops_blocking_its_path(self):
        """取消成功后: 迟到写入不落库, 也不再阻挡本路后续写入。"""
        self.d.configure(10, 3, {"collector_a": 1500, "collector_b": 150})
        r1 = self.a.push_reading(21.0)          # due at ~+1.5s
        time.sleep(0.05)
        r2 = self.a.push_reading(22.0)          # due at ~+1.55s
        self.assertTrue(self.worker.cancel(r1["id"]))
        t_cancel = time.time()
        self.assertTrue(self.wait_for(
            lambda: self.worker.status_of(r2["id"]) == drill.COMMITTED,
            timeout=3))
        elapsed = time.time() - t_cancel
        # r2 只等自己的延时(~1.5s), 没有排在 r1 的剩余延时之后再等一轮
        # (旧实现要到 ~3s 才落库)。
        self.assertLess(elapsed, 2.2)
        # 但取消也没有让 r2 提前: 它仍经过了本路设定的完整延时。
        self.assertGreater(elapsed, 1.2)
        # 迟到的 r1 写入没有落库, 且留在补传清单。
        self.assertEqual(self.worker.status_of(r1["id"]), drill.CANCELLED)
        rows = [r["reading_id"] for r in self.worker.committed_rows()]
        self.assertNotIn(r1["id"], rows)
        self.assertIn(r2["id"], rows)
        info = self.a.to_dict()
        self.assertIn(r1["id"], info["needs_resend"])
        self.assertIn(r1["id"], info["cancelled"])
        self.assertNotIn(r1["id"], info["committed"])

    def test_drain_waits_for_delayed_commit_then_close(self):
        """停收后排空会等到延时结束的提交, 之后按原条件关库。"""
        self.d.configure(12, 3, {"collector_a": 1200, "collector_b": 150})
        self.d.trigger_alarm()
        self.wait_for(lambda: len(self.a.history) >= 1)
        r = self.a.push_reading(55.0)           # 停收前最后一刻受理
        self.d.stop_collector("collector_a")
        self.d.stop_collector("collector_b")
        self.assertTrue(self.wait_for(lambda: self.d.both_stopped, timeout=15))
        # 排空确实等到了这笔 1.2s 延时的提交。
        self.assertGreaterEqual(
            self.a.drain_confirmed_at - self.a.stopped_at, 1.0)
        self.assertEqual(self.worker.status_of(r["id"]), drill.COMMITTED)
        for c in (self.a, self.b):
            self.assertEqual(c.uncommitted_ids(), [])
        snap = self.d.close_or_fail()
        self.assertEqual(snap["state"], drill.CLOSED)


class TestDrillShutdown(Base):
    def test_successful_close(self):
        self.d.trigger_alarm()
        self.wait_for(lambda: len(self.a.history) >= 1 and len(self.b.history) >= 1)
        self.d.stop_collector("collector_a")
        self.d.stop_collector("collector_b")
        self.assertTrue(self.wait_for(lambda: self.d.both_stopped))
        snap = self.d.close_or_fail()
        self.assertEqual(snap["state"], drill.CLOSED)
        self.assertIsNotNone(snap["closed_at"])
        self.assertGreater(snap["closed_at"], snap["stop_requested_at"])
        self.assertIsNone(snap["failure_reason"])
        # Everything committed was committed; nothing pending.
        for c in snap["collectors"]:
            self.assertEqual(c["in_flight"], [])
            self.assertEqual(c["needs_resend"], [])
            self.assertGreater(len(c["committed"]), 0)

    def test_close_requires_both_paths_stopped(self):
        self.d.trigger_alarm()
        self.wait_for(lambda: len(self.a.history) >= 1)
        self.d.stop_collector("collector_a")
        self.assertTrue(self.wait_for(lambda: self.a.state == drill.STOPPED))
        snap = self.d.close_or_fail()   # B is still collecting
        self.assertNotEqual(snap["state"], drill.CLOSED)
        self.assertIn("仍有采集路未停收", snap["failure_reason"])
        self.assertEqual(self.b.state, drill.COLLECTING)
        self.assertIsNone(snap["closed_at"])

    def test_close_refused_inside_reserve_window(self):
        self.d.configure(4, 3.5, {"collector_a": 100, "collector_b": 100})
        self.d.trigger_alarm()
        time.sleep(0.5)
        self.d.stop_collector("collector_a")
        self.d.stop_collector("collector_b")
        self.assertTrue(self.wait_for(lambda: self.d.both_stopped))
        time.sleep(1.5)  # remaining < 3.5s reserve
        snap = self.d.close_or_fail()
        self.assertNotEqual(snap["state"], drill.CLOSED)
        self.assertIn("关库预留", snap["failure_reason"])
        self.assertIsNone(snap["closed_at"])
        self.assertTrue(self.wait_for(lambda: self.d.state == drill.FAILED, timeout=4))

    def test_too_slow_means_shutdown_failed(self):
        self.d.configure(2.5, 1.0, {"collector_a": 3000, "collector_b": 3000})
        self.d.trigger_alarm()
        time.sleep(0.3)
        self.d.stop_collector("collector_a")
        self.d.stop_collector("collector_b")
        self.assertTrue(self.wait_for(lambda: self.d.state == drill.FAILED, timeout=5))
        snap = self.d.snapshot()
        self.assertEqual(snap["state"], drill.FAILED)
        self.assertIn("断电时刻已到", snap["failure_reason"])

    def test_deadline_failure_even_without_stops(self):
        self.d.configure(2, 1, {"collector_a": 100, "collector_b": 100})
        self.d.trigger_alarm()
        self.assertTrue(self.wait_for(lambda: self.d.state == drill.FAILED, timeout=4))
        self.assertIsNone(self.d.closed_at)

    def test_cancelled_write_is_not_in_database(self):
        self.d.configure(10, 3, {"collector_a": 800, "collector_b": 800})
        self.d.trigger_alarm()
        self.wait_for(lambda: len(self.a.history) >= 1)
        r = self.a.push_reading(77.0)
        self.a.cancel_uncommitted()
        self.d.stop_collector("collector_a")
        self.d.stop_collector("collector_b")
        self.assertTrue(self.wait_for(lambda: self.d.both_stopped))
        snap = self.d.close_or_fail()
        if self.d.state == drill.CLOSED:
            self.assertNotIn(
                r["id"],
                [row["reading_id"] for row in self.worker.committed_rows()],
            )
            self.assertIn(r["id"], snap["collectors"][0]["needs_resend"])

    def test_configure_rejects_bad_values(self):
        with self.assertRaises(ValueError):
            self.d.configure(10, 10, {})     # reserve == countdown
        with self.assertRaises(ValueError):
            self.d.configure(0, 1, {})
        with self.assertRaises(ValueError):
            self.d.configure(10, 3, {"collector_a": -1})
        with self.assertRaises(ValueError):
            self.d.configure(10, 3, {"nope": 100})


if __name__ == "__main__":
    unittest.main(verbosity=2)
