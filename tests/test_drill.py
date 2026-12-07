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
