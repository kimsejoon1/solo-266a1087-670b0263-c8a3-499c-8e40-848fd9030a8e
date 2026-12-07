/* UPS 停机演练操作页前端 */
(() => {
  const COLLECTORS = ["collector_a", "collector_b"];
  const LABELS = { collector_a: "采集路 A", collector_b: "采集路 B" };
  const DRILL_LABELS = {
    idle: "待命",
    alarmed: "告警倒计时",
    shutting: "停收排空中",
    reserved: "关库锁定",
    closed: "已关库",
    failed: "停机失败",
  };
  const COLLECTOR_LABELS = {
    idle: "待告警",
    collecting: "采集中",
    draining: "排空中",
    stopped: "已停收",
  };

  const el = (id) => document.getElementById(id);
  const logEl = el("log");
  let lastDrillState = "idle";
  let lastFailure = null;
  let pollTimer = null;

  function log(message, cls = "") {
    const line = document.createElement("div");
    if (cls) line.className = cls;
    const stamp = new Date().toLocaleTimeString("zh-CN", { hour12: false });
    line.textContent = `[${stamp}] ${message}`;
    logEl.appendChild(line);
    while (logEl.childElementCount > 200) logEl.removeChild(logEl.firstChild);
    logEl.scrollTop = logEl.scrollHeight;
  }

  function fmtTime(value) {
    if (value === null || value === undefined) return "--";
    return new Date(value * 1000).toLocaleTimeString("zh-CN", {
      hour12: false,
      hour: "2-digit",
      minute: "2-digit",
      second: "2-digit",
    }) + "." + String(Math.floor(value * 1000) % 1000).padStart(3, "0");
  }

  async function api(path, options = {}) {
    const res = await fetch(path, {
      headers: { "Content-Type": "application/json" },
      ...options,
    });
    let body = null;
    try { body = await res.json(); } catch (_) { body = null; }
    if (!res.ok) {
      throw new Error((body && body.error) || `请求失败 (${res.status})`);
    }
    return body;
  }

  function setList(card, listSel, countSel, ids) {
    const list = card.querySelector(listSel);
    card.querySelector(countSel).textContent = ids.length;
    if (ids.length) {
      list.textContent = ids.join("\n");
      list.classList.remove("empty");
    } else {
      list.textContent = "暂无";
      list.classList.add("empty");
    }
  }

  function render(snap) {
    if (!snap) return;
    const state = snap.state;
    const remaining = snap.remaining_s ?? 0;

    // Global status
    const badge = el("status-badge");
    badge.textContent = DRILL_LABELS[state] || state;
    badge.className = `badge ${state}`;
    let detail = "尚未触发告警";
    if (state === "alarmed") detail = `倒计时 ${remaining.toFixed(2)}s`;
    else if (state === "shutting") detail = "等待两路排空并确认在途写入";
    else if (state === "reserved") detail = "已锁定关库窗口，正在关库";
    else if (state === "closed") detail = "数据库已安全关闭";
    else if (state === "failed") detail = `停机失败：${snap.failure_reason || ""}`;
    el("status-detail").textContent = detail;

    // Timeline
    el("alarm-at").textContent = fmtTime(snap.alarm_at);
    el("deadline-at").textContent = fmtTime(snap.deadline_at);
    el("stop-at").textContent = fmtTime(snap.stop_requested_at);
    el("reserve-at").textContent = fmtTime(snap.reserved_at);
    el("closed-at").textContent = fmtTime(snap.closed_at);

    el("countdown-label").textContent =
      state === "closed" ? "已关库，剩余" :
      state === "failed" ? "已断电，剩余" : "距离断电";
    el("countdown-value").textContent =
      state === "idle" ? "--" : `${(remaining ?? 0).toFixed(2)}s`;

    const total = snap.countdown_s || 1;
    const pct = Math.max(0, Math.min(100, ((remaining ?? total) / total) * 100));
    const fill = el("progress-fill");
    fill.style.width = `${pct}%`;
    fill.style.background =
      state === "closed" ? "#3fb950" :
      state === "failed" ? "#f85149" :
      remaining <= snap.close_reserve_s ? "#f85149" :
      remaining <= snap.close_reserve_s * 2 ? "#d29922" : "#388bfd";

    const banner = el("close-banner");
    banner.className = "banner hidden";
    if (state === "closed") {
      banner.textContent = "停机成功：两路已停收并排空，在途写入均已确认提交或取消，数据库已关闭。";
      banner.classList.add("success");
      banner.classList.remove("hidden");
    } else if (state === "failed") {
      banner.textContent = `停机失败：${snap.failure_reason || "未能在断电前完成关库"}`;
      banner.classList.add("failure");
      banner.classList.remove("hidden");
    } else if (state === "reserved") {
      banner.textContent = "已进入关库预留窗口，正在关闭数据库。";
      banner.classList.add("info");
      banner.classList.remove("hidden");
    }

    // Global buttons
    const idle = state === "idle";
    el("btn-alarm").disabled = !idle;
    el("btn-configure").disabled = !idle;
    el("btn-close").disabled = !(
      snap.both_stopped && state !== "closed" && state !== "failed"
    );

    // Per-collector cards
    for (const name of COLLECTORS) {
      const card = el(`card-${name}`);
      const info = snap.collectors.find((c) => c.name === name);
      const stateEl = el(`state-${name}`);
      stateEl.textContent = COLLECTOR_LABELS[info.state] || info.state;
      stateEl.className = `badge ${info.state}`;

      card.querySelector(".stop-time").textContent = fmtTime(info.stopped_at);
      card.querySelector(".drain-time").textContent = fmtTime(info.drain_confirmed_at);
      card.querySelector(".delay-time").textContent = `${info.delay_ms} ms`;

      card.querySelector(".stop-btn").disabled = info.state !== "collecting";
      // 试送 stays clickable for the whole drill: after a path stops the
      // page must be able to show that the reading is refused.
      card.querySelector(".push-btn").disabled =
        state === "closed" || state === "failed" || state === "idle";
      card.querySelector(".cancel-btn").disabled = info.in_flight.length === 0;

      setList(card, ".committed-list", ".committed-count", info.committed);
      setList(card, ".resend-list", ".resend-count", info.needs_resend);
      setList(card, ".inflight-list", ".inflight-count", info.in_flight);
      setList(card, ".cancelled-list", ".cancelled-count", info.cancelled);
    }

    const committed = snap.collectors.reduce((n, c) => n + c.committed.length, 0);
    const resend = snap.collectors.reduce((n, c) => n + c.needs_resend.length, 0);
    el("sqlite-count").textContent =
      `SQLite 已落库 ${committed} 条 · 需补传 ${resend} 条`;

    // State-change log (once per transition)
    if (state !== lastDrillState) {
      log(`演练状态：${DRILL_LABELS[lastDrillState] || lastDrillState} → ${DRILL_LABELS[state] || state}`,
        state === "failed" ? "alert" : state === "closed" ? "ok" : "");
      lastDrillState = state;
    }
    if (state === "failed" && snap.failure_reason !== lastFailure) {
      log(`停机失败：${snap.failure_reason}`, "alert");
      lastFailure = snap.failure_reason;
    }
  }

  async function refresh() {
    try {
      render(await api("/api/state"));
    } catch (err) {
      log(`刷新状态失败：${err.message}`, "alert");
    }
  }

  async function doConfigure() {
    const payload = {
      countdown_s: Number(el("countdown").value),
      close_reserve_s: Number(el("reserve").value),
      delays: {},
    };
    for (const name of COLLECTORS) {
      payload.delays[name] = Number(el(`delay-${name}`).value);
    }
    try {
      const snap = await api("/api/configure", {
        method: "POST", body: JSON.stringify(payload),
      });
      render(snap);
      const delays = snap.collectors.map((c) => c.delay_ms + "ms").join(" / ");
      log(`参数已应用：倒计时 ${snap.countdown_s}s，关库预留 ` +
        `${snap.close_reserve_s}s，写入延时 ${delays}`, "ok");
    } catch (err) {
      log(`参数无效：${err.message}`, "alert");
    }
  }

  async function doAlarm() {
    try {
      render(await api("/api/alarm", { method: "POST" }));
      log("已触发 UPS 低电量告警：两路开始采集，断电倒计时启动。", "warn");
    } catch (err) {
      log(`触发告警失败：${err.message}`, "alert");
    }
  }

  async function doStop(name) {
    try {
      const snap = await api(`/api/stop/${name}`, { method: "POST" });
      render(snap);
      const info = snap.collectors.find((c) => c.name === name);
      log(`${LABELS[name]} 已停收，进入排空：此后拒收新读数。` +
        (info.drain_confirmed_at ? " 排空已确认。" : " 等待在途写入提交或取消。"), "warn");
    } catch (err) {
      log(`停收 ${LABELS[name]} 失败：${err.message}`, "alert");
    }
  }

  async function doPush(name) {
    const input = el(`card-${name}`).querySelector(".push-value");
    const value = Number(input.value);
    try {
      const res = await api(`/api/push/${name}`, {
        method: "POST", body: JSON.stringify({ value }),
      });
      render(res.state);
      if (res.reading.status === "rejected") {
        log(`${LABELS[name]} 已停收，拒收新读数（试送被拒）。`, "alert");
      } else if (res.reading.status === "committed") {
        log(`试送读数 ${res.reading.id} = ${value} 已落库。`, "ok");
      } else {
        log(`试送读数 ${res.reading.id} = ${value} 已受理，等待写入确认。`);
      }
    } catch (err) {
      log(`试送失败：${err.message}`, "alert");
    }
  }

  async function doCancel(name) {
    try {
      const res = await api(`/api/cancel/${name}`, { method: "POST" });
      render(res.state);
      if (res.cancelled.length) {
        log(`${LABELS[name]} 已取消写入：${res.cancelled.join("、")}；不会落库，需补传。`, "warn");
      } else {
        log(`${LABELS[name]} 没有可取消的在途写入。`, "warn");
      }
    } catch (err) {
      log(`取消写入失败：${err.message}`, "alert");
    }
  }

  async function doClose() {
    try {
      const snap = await api("/api/close", { method: "POST" });
      render(snap);
      if (snap.state === "closed") log("关库成功。", "ok");
      else if (snap.state === "failed") log(`关库失败：${snap.failure_reason}`, "alert");
    } catch (err) {
      log(`关库失败：${err.message}`, "alert");
    }
  }

  async function doReset() {
    try {
      const snap = await api("/api/reset", { method: "POST" });
      render(snap);
      // Reset starts a fresh drill with default parameters; reload so the
      // form inputs show those defaults instead of the stale values.
      window.location.reload();
    } catch (err) {
      log(`重置失败：${err.message}`, "alert");
    }
  }

  function bind() {
    el("btn-configure").addEventListener("click", doConfigure);
    el("btn-alarm").addEventListener("click", doAlarm);
    el("btn-close").addEventListener("click", doClose);
    el("btn-reset").addEventListener("click", doReset);
    for (const name of COLLECTORS) {
      const card = el(`card-${name}`);
      card.querySelector(".stop-btn").addEventListener("click", () => doStop(name));
      card.querySelector(".push-btn").addEventListener("click", () => doPush(name));
      card.querySelector(".cancel-btn").addEventListener("click", () => doCancel(name));
    }
  }

  bind();
  refresh();
  pollTimer = setInterval(refresh, 500);
})();
