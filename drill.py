"""Drill engine for a UPS low-battery shutdown rehearsal.

Three moving parts, deliberately separated so the invariants are easy to
reason about:

* ``IngestWorker`` - the single process that writes to SQLite.  It owns one
  lane per acquisition path, one writer thread, the per-path write delay
  and the cancellation ledger.  Nothing else ever touches the database.
* ``Collector`` - one per measurement path.  A collector creates readings,
  can be stopped independently, and reports exactly which readings were
  committed and which still need re-transmission.
* ``Drill`` - orchestrates the shutdown: countdown, stop-collect, drain
  confirmation, close reservation and final close.

Invariants enforced here (and covered by tests):

1. A reading lands in exactly one bucket per path:
   - ``committed``: INSERT + COMMIT succeeded (also in SQLite).
   - ``needs_resend``: accepted, interrupted or cancelled before COMMIT
     (never in SQLite).  Cancelled ids appear here and in ``cancelled``.
   The two lists never overlap.
2. Each accepted reading waits out its own path's simulated write delay
   (``due_at = accepted_at + delay``) before it may commit, and every
   commit is issued by the same single writer thread.  Lanes are
   independent: a path with a long delay never holds back another path's
   readings, and within one lane non-cancelled readings commit in
   acceptance order.
3. A cancelled write is dropped from its lane at once, so it neither
   lands in SQLite when its (late) write would have finished nor blocks
   the readings accepted after it on the same path.  A cancel that
   arrives after the rows were committed cannot change history:
   ``cancel()`` reports False and the reading stays listed as committed.
4. Closing the database requires: both collectors stopped *and* draining
   finished *and* every accepted reading confirmed committed/cancelled
   *and* at least ``close_reserve_s`` seconds left before the deadline.
   A close attempted sooner is refused while time remains; if the
   deadline arrives with the database still open, the drill is reported
   as 停机失败.
"""

from __future__ import annotations

import collections
import itertools
import os
import sqlite3
import threading
import time
from typing import Deque, Dict, List, Optional, Tuple

# Reading lifecycle states
PENDING = "pending"        # accepted, waiting out its path delay in the lane
RUNNING = "running"        # delay elapsed, commit in progress on the writer
COMMITTED = "committed"
CANCELLED = "cancelled"
REJECTED = "rejected"      # refused because the collector was stopped

FINAL_STATES = (COMMITTED, CANCELLED, REJECTED)

# Collector lifecycle states
IDLE_C = "idle"            # before the alarm: not acquiring yet
COLLECTING = "collecting"
DRAINING = "draining"
STOPPED = "stopped"

# Drill lifecycle states
IDLE = "idle"
ALARMED = "alarmed"        # countdown running, collectors still open
SHUTTING = "shutting"      # stop-collect called, waiting for drains
RESERVED = "reserved"      # close reservation granted, final close pending
CLOSED = "closed"
FAILED = "failed"          # 停机失败



def _next_id(collector_name: str, seq: int) -> str:
    # "collector_a" -> "A", so ids read like R-A-0001 / R-B-0001.
    token = collector_name.rsplit("_", 1)[-1].upper()
    return f"R-{token}-{seq:04d}"


def _now() -> float:
    return time.time()


def _ts(value: Optional[float]) -> Optional[float]:
    """Round timestamps for display; keep None."""
    if value is None:
        return None
    return round(value, 3)


def _public(rec: dict) -> dict:
    return {
        "id": rec["id"],
        "collector": rec["collector"],
        "value": rec["value"],
        "source": rec.get("source", "collector"),
        "created_at": _ts(rec["created_at"]),
        "status": rec["status"],
        "committed_at": _ts(rec.get("committed_at")),
        "cancelled_at": _ts(rec.get("cancelled_at")),
    }


class IngestWorker:
    """Single writer process for the SQLite database.

    Scheduling model: every acquisition path owns a lane (an ordered
    deque).  ``submit`` appends the reading to its lane stamped with
    ``due_at = now + path_delay`` - the simulated write latency that each
    reading must still wait out.  The single writer thread always commits
    the earliest-due lane head, so a slow path's long delay never holds
    back another path's readings, while one lane's non-cancelled readings
    keep their acceptance order.  ``cancel`` removes the reading from its
    lane immediately: the late write never lands and stops blocking the
    readings queued behind it on the same path.  Only the writer thread
    ever executes INSERT/COMMIT, so SQLite still sees exactly one writer.
    """

    def __init__(self, db_path: str):
        self.db_path = db_path
        self._lock = threading.RLock()
        self._cv = threading.Condition(self._lock)
        # Per-path ordered lanes of {"id", "collector", "due_at"}.
        self._lanes: Dict[str, Deque[dict]] = {}
        self._flush_waiters: List[threading.Event] = []
        self._stop = False
        self._cancelled: set[str] = set()
        self._readings: Dict[str, dict] = {}
        self._delays: Dict[str, int] = {}
        self._closed = False
        self._conn: Optional[sqlite3.Connection] = None
        self._thread = threading.Thread(
            target=self._run, name="ingest-writer", daemon=True
        )
        self._init_db()
        self._thread.start()

    # -- schema -----------------------------------------------------------
    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=FULL")
        return conn

    def _init_db(self) -> None:
        conn = self._connect()
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS readings (
                reading_id   TEXT NOT NULL UNIQUE,
                collector    TEXT NOT NULL,
                value        REAL NOT NULL,
                created_at   REAL NOT NULL,
                committed_at REAL NOT NULL
            );
            """
        )
        conn.commit()
        self._conn = conn

    # -- configuration ----------------------------------------------------
    def set_delays(self, delays: Dict[str, int]) -> None:
        with self._lock:
            self._delays = {k: int(v) for k, v in delays.items()}

    # -- API used by Collector -------------------------------------------
    def register(self, reading_id: str, collector_name: str, value: float) -> None:
        with self._lock:
            self._readings[reading_id] = {
                "id": reading_id,
                "collector": collector_name,
                "value": float(value),
                "created_at": _now(),
                "status": PENDING,
                "committed_at": None,
                "cancelled_at": None,
            }

    def status_of(self, reading_id: str) -> str:
        with self._lock:
            r = self._readings.get(reading_id)
            return r["status"] if r else "unknown"

    def details_of(self, reading_id: str) -> Optional[dict]:
        with self._lock:
            r = self._readings.get(reading_id)
            return _public(r) if r else None

    def cancel(self, reading_id: str) -> bool:
        """Cancel an accepted-but-uncommitted reading.

        Returns True only when the cancellation actually prevented a
        commit (the reading was PENDING or RUNNING).  A successful cancel
        also evicts the reading from its lane at once, so it no longer
        blocks the readings accepted after it on the same path.
        """
        with self._cv:
            r = self._readings.get(reading_id)
            if r is None:
                return False
            if r["status"] in FINAL_STATES:
                return False
            self._cancelled.add(reading_id)
            r["status"] = CANCELLED
            r["cancelled_at"] = _now()
            lane = self._lanes.get(r["collector"])
            if lane:
                for i, entry in enumerate(lane):
                    if entry["id"] == reading_id:
                        del lane[i]
                        break
            self._cv.notify_all()
            return True

    def submit(self, batch: List[dict]) -> None:
        """Hand a batch to the writer.  Each item: id (+collector).

        The reading joins the tail of its path's lane and becomes
        eligible to commit once its own path delay has elapsed.
        """
        with self._cv:
            if self._closed or self._stop:
                return
            for item in batch:
                rid = item["id"]
                rec = self._readings.get(rid)
                if rec is None or rec["status"] != PENDING:
                    continue
                if rid in self._cancelled:
                    continue
                collector = rec["collector"]
                delay = self._delays.get(collector, 0) / 1000.0
                self._lanes.setdefault(collector, collections.deque()).append(
                    {"id": rid, "collector": collector, "due_at": _now() + delay}
                )
            self._cv.notify_all()

    def flush(self, timeout: float = 8.0) -> None:
        """Block until every already-submitted reading has been dealt with."""
        with self._cv:
            if self._closed:
                return
            done = threading.Event()
            self._flush_waiters.append(done)
            # Lanes may already be empty; check before waiting.
            self._signal_flushes_locked()
        done.wait(timeout)

    def snapshot(self) -> List[dict]:
        with self._lock:
            return [_public(r) for r in self._readings.values()]

    def committed_rows(self) -> List[dict]:
        """Read back the committed rows, even after the writer was closed."""
        with self._lock:
            conn = self._conn
        close_after = False
        if conn is None:
            if not os.path.exists(self.db_path):
                return []
            conn = sqlite3.connect(self.db_path)
            conn.row_factory = sqlite3.Row
            close_after = True
        rows = conn.execute(
            "SELECT reading_id, collector, value, created_at, committed_at "
            "FROM readings ORDER BY committed_at"
        ).fetchall()
        out = [dict(r) for r in rows]
        if close_after:
            conn.close()
        return out

    def close(self) -> None:
        """Stop the writer and close the SQLite connection.  Idempotent.

        Waits (bounded) for the lanes to drain first, so any reading
        still waiting out its delay at call time is allowed to finish
        (respecting a cancel that lands meanwhile).  Whatever remains
        unsettled after that stays non-committed and needs re-transmission.
        """
        with self._cv:
            if self._closed:
                return
        self.flush()
        with self._cv:
            self._stop = True
            self._cv.notify_all()
        self._thread.join(timeout=5)
        with self._cv:
            self._closed = True
            if self._conn is not None:
                self._conn.commit()
                self._conn.close()
                self._conn = None
            # Release anyone still waiting on a flush.
            waiters, self._flush_waiters = self._flush_waiters, []
        for ev in waiters:
            ev.set()

    # -- writer -----------------------------------------------------------
    def _signal_flushes_locked(self) -> None:
        """Release flush waiters once no lane holds any reading."""
        if not self._flush_waiters:
            return
        if any(self._lanes.values()):
            return
        waiters, self._flush_waiters = self._flush_waiters, []
        for ev in waiters:
            ev.set()

    def _earliest_due_locked(self) -> Optional[dict]:
        """Earliest-due lane head, dropping entries that may not commit.

        Cancelled or otherwise non-pending heads are removed here as a
        backstop (``cancel`` already evicts them), so a dead entry can
        never jam its lane.
        """
        best = None
        for lane in self._lanes.values():
            while lane:
                head = lane[0]
                rid = head["id"]
                rec = self._readings.get(rid)
                if rec is None or rec["status"] != PENDING or rid in self._cancelled:
                    lane.popleft()
                    continue
                break
            if lane and (best is None or lane[0]["due_at"] < best["due_at"]):
                best = lane[0]
        return best

    def _run(self) -> None:
        while True:
            with self._cv:
                if self._stop:
                    return
                self._signal_flushes_locked()
                entry = self._earliest_due_locked()
                if entry is None:
                    self._cv.wait()
                    continue
                remaining = entry["due_at"] - _now()
                if remaining > 0:
                    # Sleep without holding the lock: a cancel or a new,
                    # earlier-due submission wakes us and is re-evaluated.
                    self._cv.wait(timeout=remaining)
                    continue
                lane = self._lanes[entry["collector"]]
                lane.popleft()
                try:
                    self._commit_one_locked(entry["id"])
                except Exception as exc:  # a failed commit stays non-committed
                    print(f"[writer] commit failed: {exc!r}", flush=True)
                    self._fail_reading_locked(entry["id"])

    def _fail_reading_locked(self, reading_id: str) -> None:
        """A commit that errored must not leave the reading looking in flight."""
        rec = self._readings.get(reading_id)
        if rec and rec["status"] not in FINAL_STATES:
            rec["status"] = CANCELLED
            rec["cancelled_at"] = _now()

    def _commit_one_locked(self, reading_id: str) -> None:
        """INSERT + COMMIT one due reading.  Runs on the writer thread only."""
        rec = self._readings.get(reading_id)
        if rec is None:
            return
        # Last-moment check: a cancellation that arrived while this write
        # was waiting out its delay wins even though the write matured.
        if reading_id in self._cancelled or rec["status"] != PENDING:
            return
        if self._closed or self._conn is None:
            return
        rec["status"] = RUNNING
        try:
            self._conn.execute(
                "INSERT INTO readings "
                "(reading_id, collector, value, created_at, committed_at) "
                "VALUES (?, ?, ?, ?, ?)",
                (reading_id, rec["collector"], rec["value"],
                 rec["created_at"], _now()),
            )
            self._conn.commit()
        except Exception:
            self._conn.rollback()
            raise
        rec["status"] = COMMITTED
        rec["committed_at"] = _now()


class Collector:
    """One acquisition path.  Stopping is independent from the other path."""

    def __init__(self, name: str, delay_ms: int = 500):
        self.name = name
        self.delay_ms = int(delay_ms)
        self.state = IDLE_C
        self.stopped_at: Optional[float] = None
        self.drain_started_at: Optional[float] = None
        self.drain_confirmed_at: Optional[float] = None
        self.drain_timeout_s: float = 5.0
        # Every reading accepted by this collector, keyed by id.
        self.history: Dict[str, dict] = {}
        self._pending: set[str] = set()   # accepted, not yet final
        self._lock = threading.Lock()
        self._worker: Optional[IngestWorker] = None
        self._seq = itertools.count(1)

    def bind(self, worker: IngestWorker) -> None:
        self._worker = worker

    @property
    def worker(self) -> IngestWorker:
        assert self._worker is not None
        return self._worker

    # -- producing readings ------------------------------------------------
    def take_reading(self, value: Optional[float] = None) -> dict:
        """Normal acquisition tick."""
        if value is None:
            value = round(20 + next(self._seq) * 0.5, 2)
        return self._accept(value, source="collector")

    def push_reading(self, value: float) -> dict:
        """Manual re-send ("试送") from the web page."""
        return self._accept(value, source="manual")

    def _accept(self, value: float, source: str) -> dict:
        with self._lock:
            if self.state != COLLECTING:
                # Refuse while draining or stopped: 排空后拒收新读数.
                return {"id": None, "status": REJECTED, "collector": self.name}
            rid = _next_id(self.name, next(self._seq))
            self.worker.register(rid, self.name, float(value))
            rec = {
                "id": rid,
                "collector": self.name,
                "value": float(value),
                "created_at": _now(),
                "source": source,
                "status": PENDING,
            }
            self.history[rid] = rec
            self._pending.add(rid)
            # Submit while still holding the collector lock so the lane
            # order always matches this path's acceptance order, even if
            # the acquisition loop and a manual push race each other.
            self.worker.submit([{"id": rid, "collector": self.name}])
        return _public(rec)

    # -- stopping / draining -----------------------------------------------
    def stop(self) -> bool:
        """Stop collecting.  Returns False if it was already stopped."""
        with self._lock:
            if self.state != COLLECTING:
                return False
            self.state = DRAINING
            self.stopped_at = _now()
            self.drain_started_at = _now()
            return True

    def drain(self) -> None:
        """Wait for accepted readings to become committed or cancelled.

        The bound is generous: the simulated write delay of this path plus
        the close reserve, so a slow-but-healthy write is still confirmed
        rather than prematurely written off.
        """
        with self._lock:
            pending = set(self._pending)
        timeout = max(
            self.drain_timeout_s,
            self.delay_ms / 1000.0 * 3 + 1.0,
        )
        limit = _now() + timeout
        for rid in pending:
            while _now() < limit:
                if self.worker.status_of(rid) in FINAL_STATES:
                    break
                time.sleep(0.01)
        self._reconcile()
        with self._lock:
            self.state = STOPPED
            self.drain_confirmed_at = _now()

    def _reconcile(self) -> None:
        """Copy the worker's authoritative statuses into local history."""
        if self._worker is None:
            return
        with self._lock:
            ids = list(self.history)
        details = {}
        for rid in ids:
            d = self.worker.details_of(rid)
            if d is not None:
                details[rid] = d
        with self._lock:
            for rid, detail in details.items():
                rec = self.history[rid]
                rec["status"] = detail["status"]
                rec["committed_at"] = detail["committed_at"]
                rec["cancelled_at"] = detail["cancelled_at"]
            self._pending = {
                rid for rid, rec in self.history.items()
                if rec["status"] not in FINAL_STATES
            }

    def cancel_uncommitted(self) -> List[str]:
        """Cancel every accepted-but-uncommitted reading for this path."""
        self._reconcile()
        with self._lock:
            targets = [
                rid for rid, rec in self.history.items()
                if rec["status"] not in FINAL_STATES
            ]
        cancelled = [rid for rid in targets if self.worker.cancel(rid)]
        self._reconcile()
        return cancelled

    def uncommitted_ids(self) -> List[str]:
        """Accepted but not committed -> must be re-transmitted."""
        self._reconcile()
        with self._lock:
            return sorted(
                rid for rid, rec in self.history.items()
                if rec["status"] not in (COMMITTED, REJECTED)
            )

    def committed_ids(self) -> List[str]:
        self._reconcile()
        with self._lock:
            return sorted(
                rid for rid, rec in self.history.items()
                if rec["status"] == COMMITTED
            )

    def to_dict(self) -> dict:
        self._reconcile()
        with self._lock:
            committed = sorted(
                rid for rid, r in self.history.items()
                if r["status"] == COMMITTED
            )
            # A cancelled write was never committed, so its reading still
            # needs re-transmission.  Rejected readings were never accepted.
            needs_resend = sorted(
                rid for rid, r in self.history.items()
                if r["status"] in (PENDING, RUNNING, CANCELLED)
            )
            cancelled = sorted(
                rid for rid, r in self.history.items()
                if r["status"] == CANCELLED
            )
            return {
                "name": self.name,
                "state": self.state,
                "delay_ms": self.delay_ms,
                "stopped_at": _ts(self.stopped_at),
                "drain_started_at": _ts(self.drain_started_at),
                "drain_confirmed_at": _ts(self.drain_confirmed_at),
                "in_flight": sorted(
                    rid for rid, r in self.history.items()
                    if r["status"] in (PENDING, RUNNING)
                ),
                "committed": committed,
                "cancelled": cancelled,
                "needs_resend": needs_resend,
                "rejected": sorted(
                    rid for rid, r in self.history.items()
                    if r["status"] == REJECTED
                ),
                "readings": [_public(r) for r in self.history.values()],
            }


class Drill:
    """Shutdown rehearsal orchestration."""

    def __init__(self, worker: IngestWorker, collectors: Dict[str, Collector]):
        self.worker = worker
        self.collectors = collectors
        self._lock = threading.RLock()
        self.state = IDLE
        self.alarm_at: Optional[float] = None
        self.deadline_at: Optional[float] = None
        self.close_reserve_s: float = 5.0
        self.countdown_s: float = 15.0
        self.stop_requested_at: Optional[float] = None
        self.reserved_at: Optional[float] = None
        self.closed_at: Optional[float] = None
        self.failure_reason: Optional[str] = None
        self._closing = False
        self._watchdog: Optional[threading.Thread] = None

    # -- configuration ------------------------------------------------------
    def configure(self, countdown_s: float, close_reserve_s: float,
                  delays: Dict[str, int]) -> None:
        with self._lock:
            if self.state != IDLE:
                raise ValueError("演练已启动，不能再修改参数")
            if not (1 <= countdown_s <= 300):
                raise ValueError("断电倒计时必须在 1..300 秒之间")
            if not (1 <= close_reserve_s <= 120):
                raise ValueError("关库预留时长必须在 1..120 秒之间")
            if close_reserve_s >= countdown_s:
                raise ValueError("关库预留时长必须小于断电倒计时")
            for name, d in delays.items():
                if name not in self.collectors:
                    raise ValueError(f"未知采集路: {name}")
                if not (0 <= int(d) <= 10000):
                    raise ValueError("写入延时必须在 0..10000 毫秒之间")
            self.countdown_s = float(countdown_s)
            self.close_reserve_s = float(close_reserve_s)
            for name, d in delays.items():
                self.collectors[name].delay_ms = int(d)
                self.collectors[name].drain_timeout_s = max(
                    self.collectors[name].drain_timeout_s,
                    float(close_reserve_s),
                )
            self.worker.set_delays({n: c.delay_ms for n, c in self.collectors.items()})

    # -- phase 1: alarm ------------------------------------------------------
    def trigger_alarm(self) -> dict:
        with self._lock:
            if self.state != IDLE:
                raise ValueError("演练已经启动")
            now = _now()
            self.state = ALARMED
            self.alarm_at = now
            self.deadline_at = now + self.countdown_s
            self.failure_reason = None
        for c in self.collectors.values():
            c.state = COLLECTING
            threading.Thread(
                target=self._acq_loop, args=(c,), daemon=True,
                name=f"acq-{c.name}",
            ).start()
        self._watchdog = threading.Thread(
            target=self._deadline_watch, daemon=True, name="deadline-watch"
        )
        self._watchdog.start()
        return self.snapshot()

    def _acq_loop(self, collector: Collector) -> None:
        while True:
            with self._lock:
                if collector.state != COLLECTING or self.state in (CLOSED, FAILED):
                    return
            try:
                collector.take_reading()
            except Exception as exc:  # pragma: no cover - defensive
                print(f"[acq:{collector.name}] {exc!r}", flush=True)
                return
            # Pace acquisition below the write rate so the queue holds a
            # realistic handful of readings, not an ever-growing backlog.
            # The drill's interesting in-flight window is the current write.
            time.sleep(max(0.4, collector.delay_ms / 1000.0 * 1.2))

    def _deadline_watch(self) -> None:
        with self._lock:
            deadline = self.deadline_at
        if deadline is None:
            return
        while True:
            time.sleep(0.05)
            with self._lock:
                if self.state in (CLOSED, FAILED, RESERVED):
                    return
            if _now() >= deadline:
                break
        # Deadline reached with the database still open: 停机失败.  This
        # verdict is final - no late close may mask the missed deadline.
        with self._lock:
            if self.state not in (CLOSED, FAILED, RESERVED):
                self.state = FAILED
                if not self.failure_reason:
                    self.failure_reason = (
                        "断电时刻已到，数据库仍未关闭（两路未完成停收排空或"
                        "在途写入未确认）"
                    )

    # -- phase 2: stop collecting -------------------------------------------
    def stop_collector(self, name: str) -> dict:
        with self._lock:
            if self.state not in (ALARMED, SHUTTING):
                raise ValueError("只有告警后、关库前可以停收")
            c = self.collectors.get(name)
            if c is None:
                raise ValueError(f"未知采集路: {name}")
            self.state = SHUTTING
            if self.stop_requested_at is None:
                self.stop_requested_at = _now()
            if not c.stop():
                return self.snapshot()   # already stopped: idempotent
        threading.Thread(
            target=c.drain, daemon=True, name=f"drain-{name}"
        ).start()
        return self.snapshot()

    @property
    def both_stopped(self) -> bool:
        return all(c.state == STOPPED for c in self.collectors.values())

    def _close_window_ok(self, remaining: float) -> Tuple[bool, str]:
        if remaining < self.close_reserve_s:
            return False, (
                f"距断电仅剩 {max(remaining, 0.0):.2f}s，少于关库预留 "
                f"{self.close_reserve_s:.2f}s"
            )
        not_stopped = [
            c.name for c in self.collectors.values()
            if c.state in (IDLE_C, COLLECTING)
        ]
        if not_stopped:
            return False, "仍有采集路未停收: " + ", ".join(not_stopped)
        draining = [c.name for c in self.collectors.values() if c.state == DRAINING]
        if draining:
            return False, "仍有采集路在排空: " + ", ".join(draining)
        unresolved = []
        for c in self.collectors.values():
            for rid in c.uncommitted_ids():
                if self.worker.status_of(rid) in (PENDING, RUNNING):
                    unresolved.append(rid)
        if unresolved:
            return False, "仍有未确认的在途写入: " + ", ".join(sorted(unresolved))
        return True, ""

    # -- phase 3: close ------------------------------------------------------
    def _attempt_close(self) -> dict:
        with self._lock:
            if self._closing or self.state in (CLOSED, FAILED, IDLE, RESERVED):
                return self.snapshot()
            self._closing = True
        try:
            # Flush guarantees every submitted batch reached the writer,
            # including writes that were waiting out their delay.
            self.worker.flush()
            with self._lock:
                remaining = (self.deadline_at or 0.0) - _now()
            ok, reason = self._close_window_ok(remaining)
            if not ok:
                if remaining > 0:
                    # Still time: refuse the close, say why, and keep the
                    # drill open so stop/drain can still happen.  The
                    # deadline watchdog turns an overrun into 停机失败.
                    with self._lock:
                        self.failure_reason = reason
                    return self.snapshot()
                # Out of time: this is a shutdown failure.
                with self._lock:
                    self.state = FAILED
                    self.failure_reason = reason
                return self.snapshot()
            with self._lock:
                self.state = RESERVED
                self.reserved_at = _now()
            self.worker.close()
            with self._lock:
                self.state = CLOSED
                self.closed_at = _now()
        finally:
            with self._lock:
                self._closing = False
                if self.state == RESERVED:
                    # The close did not complete; never leave the drill
                    # stuck in a state that only a successful close exits.
                    self.state = SHUTTING
                    self.failure_reason = "关库过程中断"
        return self.snapshot()

    def close_or_fail(self) -> dict:
        """Explicit/paged close request ("确认关库")."""
        with self._lock:
            if self.state in (CLOSED, FAILED):
                return self.snapshot()
            if self.state == IDLE:
                raise ValueError("尚未触发告警")
            if self.state == ALARMED:
                raise ValueError("尚未停收，不能关库")
        return self._attempt_close()

    # -- reporting -----------------------------------------------------------
    def snapshot(self) -> dict:
        with self._lock:
            remaining = None
            if self.deadline_at is not None:
                remaining = max(0.0, self.deadline_at - _now())
            state = self.state
            out = {
                "state": state,
                "alarm_at": _ts(self.alarm_at),
                "deadline_at": _ts(self.deadline_at),
                "countdown_s": self.countdown_s,
                "close_reserve_s": self.close_reserve_s,
                "remaining_s": None if remaining is None else round(remaining, 2),
                "stop_requested_at": _ts(self.stop_requested_at),
                "reserved_at": _ts(self.reserved_at),
                "closed_at": _ts(self.closed_at),
                "failure_reason": self.failure_reason,
                "both_stopped": self.both_stopped,
                "collectors": [c.to_dict() for c in self.collectors.values()],
                "server_time": _now(),
            }
            return out

    def committed_rows(self) -> List[dict]:
        return self.worker.committed_rows()
