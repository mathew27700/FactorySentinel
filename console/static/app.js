// FactorySentinel Console. Plain JavaScript, no build step. Polls the JSON API every 2 seconds.
"use strict";
const $ = (id) => document.getElementById(id);
const api = (path, opts) => fetch(path, { cache: "no-store", ...opts }).then((r) => r.json());
const fmt = (n, d = 0) => (n === null || n === undefined || Number.isNaN(+n) ? "--" : (+n).toLocaleString("en-US", { maximumFractionDigits: d, minimumFractionDigits: d }));
const ago = (iso) => { if (!iso) return ""; const s = Math.max(0, (Date.now() - new Date(iso)) / 1000); return s < 60 ? `${Math.round(s)}s` : s < 3600 ? `${Math.round(s / 60)}m` : `${Math.round(s / 3600)}h`; };
const RULE = { HIGH_VOLT: "Voltage spike", LOW_ROTATION: "Rotation drop", HIGH_PRESSURE: "Pressure spike", HIGH_VIBRATION: "Vibration spike",
  VOLT_HIGH_24H: "24h voltage high", ROTATION_LOW_24H: "24h rotation low", PRESSURE_HIGH_24H: "24h pressure high", VIBRATION_HIGH_24H: "24h vibration high" };

/* ---------- sound (Web Audio, synthesised: no files) ---------- */
const sound = { on: false, ctx: null,
  tone(freq, start, dur, type = "sine", gain = 0.06) {
    const c = this.ctx, o = c.createOscillator(), g = c.createGain();
    o.type = type; o.frequency.setValueAtTime(freq, c.currentTime + start);
    g.gain.setValueAtTime(0, c.currentTime + start); g.gain.linearRampToValueAtTime(gain, c.currentTime + start + 0.01);
    g.gain.exponentialRampToValueAtTime(0.0001, c.currentTime + start + dur);
    o.connect(g).connect(c.destination); o.start(c.currentTime + start); o.stop(c.currentTime + start + dur + 0.05);
  },
  play(kind) {
    if (!this.on || !this.ctx) return;
    if (kind === "warning") this.tone(880, 0, 0.18);
    else if (kind === "critical") { this.tone(660, 0, 0.22, "triangle", 0.08); this.tone(990, 0.16, 0.3, "triangle", 0.08); }
    else if (kind === "reject") this.tone(180, 0, 0.16, "square", 0.03);
    else if (kind === "stale") { this.tone(520, 0, 0.25, "sawtooth", 0.03); this.tone(330, 0.22, 0.35, "sawtooth", 0.03); }
    else if (kind === "ok") { this.tone(523, 0, 0.12); this.tone(784, 0.1, 0.18); }
    else if (kind === "click") this.tone(1200, 0, 0.04, "sine", 0.025);
  },
  toggle() {
    this.ctx = this.ctx || new (window.AudioContext || window.webkitAudioContext)();
    this.on = !this.on; $("soundBtn").textContent = this.on ? "🔊" : "🔇";
    toast(this.on ? "Sound on" : "Sound off", this.on ? "Pings for alerts, a blip for rejected messages." : "Press M to turn it back on.", "info");
    if (this.on) this.play("ok");
  } };

/* ---------- toasts and tooltips ---------- */
function toast(title, text, kind = "warning") {
  const t = document.createElement("div"); t.className = `toast ${kind}`; t.innerHTML = `<b>${title}</b>${text}`;
  $("toasts").prepend(t); while ($("toasts").children.length > 4) $("toasts").lastChild.remove();
  setTimeout(() => t.remove(), 5200);
}
const tipBox = $("tooltip");
document.addEventListener("mouseover", (e) => {
  const el = e.target.closest("[data-tip]"); if (!el) return;
  tipBox.textContent = el.dataset.tip; tipBox.classList.add("show");
  const r = el.getBoundingClientRect(), w = 300;
  tipBox.style.left = `${Math.min(window.innerWidth - w - 12, Math.max(12, r.left - 20))}px`;
  tipBox.style.top = `${r.bottom + 8 + 120 > window.innerHeight ? r.top - tipBox.offsetHeight - 8 : r.bottom + 8}px`;
});
document.addEventListener("mouseout", (e) => { if (e.target.closest("[data-tip]")) tipBox.classList.remove("show"); });

/* ---------- small canvas charts ---------- */
function spark(canvas, values, color, { fill = true, band = null } = {}) {
  const dpr = window.devicePixelRatio || 1, w = canvas.clientWidth, h = canvas.clientHeight;
  canvas.width = w * dpr; canvas.height = h * dpr; const c = canvas.getContext("2d"); c.scale(dpr, dpr); c.clearRect(0, 0, w, h);
  const v = values.filter((x) => x !== null && !Number.isNaN(x)); if (v.length < 2) return;
  let lo = Math.min(...v), hi = Math.max(...v); if (band) { lo = Math.min(lo, band[0]); hi = Math.max(hi, band[1]); }
  if (hi === lo) { hi += 1; lo -= 1; }
  const x = (i) => (i / (values.length - 1)) * (w - 2) + 1, y = (val) => h - 3 - ((val - lo) / (hi - lo)) * (h - 6);
  if (band) { c.fillStyle = "rgba(61,214,140,.08)"; c.fillRect(0, y(band[1]), w, y(band[0]) - y(band[1])); }
  c.beginPath(); values.forEach((val, i) => (i ? c.lineTo(x(i), y(val)) : c.moveTo(x(i), y(val))));
  c.strokeStyle = color; c.lineWidth = 1.6; c.lineJoin = "round"; c.stroke();
  if (fill) { c.lineTo(x(values.length - 1), h); c.lineTo(x(0), h); c.closePath(); const g = c.createLinearGradient(0, 0, 0, h); g.addColorStop(0, color + "55"); g.addColorStop(1, color + "00"); c.fillStyle = g; c.fill(); }
  c.beginPath(); c.arc(x(values.length - 1), y(values[values.length - 1]), 2.6, 0, 7); c.fillStyle = color; c.fill();
}

/* ---------- state ---------- */
const hist = { rate: [], since: [], alerts: [], rej: [] };
const push = (k, v) => { hist[k].push(v); if (hist[k].length > 60) hist[k].shift(); };
let seenAlerts = null, lastRejected = null, lastState = "", machinesCache = [], openMachine = null;

/* ---------- grid ---------- */
const grid = $("grid");
for (let i = 1; i <= 100; i++) {
  const cell = document.createElement("div"); cell.className = "cell"; cell.id = `m${i}`;
  cell.innerHTML = `<span class="id">${String(i).padStart(3, "0")}</span><span class="v">--</span>`;
  cell.addEventListener("click", () => { sound.play("click"); openDrawer(i); });
  grid.appendChild(cell);
}
function renderMachines(list) {
  machinesCache = list;
  for (const m of list) {
    const cell = $(`m${m.machine_id}`); if (!cell) continue;
    const status = m.volt === null ? "" : m.status;
    cell.className = `cell ${status}${m.recent_alerts > 0 ? " alerting" : ""}${m.source === "injected" ? " injected" : ""}`;
    cell.querySelector(".v").textContent = m.volt === null ? "--" : `${fmt(m.volt)}V`;
    cell.dataset.tip = m.volt === null ? `Machine ${m.machine_id}: no readings yet.` :
      `Machine ${m.machine_id} · ${m.model}, ${m.age_years} years\nvolt ${fmt(m.volt, 1)} · rotate ${fmt(m.rotate, 0)} · pressure ${fmt(m.pressure, 1)} · vibration ${fmt(m.vibration, 1)}` +
      `\nStatus: ${m.status}${m.worst_z !== null ? ` (worst z ${fmt(m.worst_z, 2)})` : ""}${m.recent_alerts ? `\nAlerts, 2 min: ${m.recent_alerts} (${RULE[m.last_rule] || m.last_rule})` : ""}`;
  }
}

/* ---------- overview, insights ---------- */
function setStatus(state, text) {
  $("status").className = `status ${state}`; $("statusText").textContent = text;
  if (lastState && state !== lastState) {
    if (state === "stale") { toast("Stream stopped", "No new reading for 15 seconds. Check the simulator, Kafka and Spark.", "critical"); sound.play("stale"); }
    if (state === "live" && lastState !== "") { toast("Stream is live", "Readings are arriving again.", "ok"); sound.play("ok"); }
  }
  lastState = state;
}
function renderOverview(o) {
  const live = o.seconds_since !== null && o.seconds_since <= 15;
  setStatus(o.seconds_since === null ? "stale" : live ? "live" : "stale", o.seconds_since === null ? "No data" : live ? "Live" : "Stale");
  $("clock").textContent = o.dataset_clock ? o.dataset_clock.replace("T", " ").slice(0, 16) + " UTC" : "--";
  $("k_rate").textContent = fmt(o.readings_per_s, 1); $("k_rate").className = `k-val mono ${o.readings_per_s >= 80 ? "good" : o.readings_per_s > 0 ? "warn" : ""}`;
  $("k_since").textContent = o.seconds_since === null ? "--" : `${fmt(o.seconds_since)}s`; $("k_since").className = `k-val mono ${o.seconds_since > 15 ? "bad" : "good"}`;
  $("k_alerts").textContent = fmt(o.alerts_5m); $("k_alerts").className = `k-val mono ${o.alerts_5m > 0 ? "warn" : ""}`;
  $("k_rej").textContent = fmt(o.rejected_5m); $("k_rej").className = `k-val mono ${o.rejected_5m > 0 ? "bad" : ""}`;
  $("k_total").textContent = fmt(o.readings); $("k_days").textContent = `${fmt(o.finished_days)} finished machine-days`;
  push("rate", +o.readings_per_s || 0); push("since", Math.min(+o.seconds_since || 0, 60)); push("alerts", +o.alerts_5m || 0); push("rej", +o.rejected_5m || 0);
  spark($("s_rate"), hist.rate, "#3DD68C"); spark($("s_since"), hist.since, "#6CB6FF"); spark($("s_alerts"), hist.alerts, "#FFB020"); spark($("s_rej"), hist.rej, "#FF5A5F");
  if (o.rejected_5m > (lastRejected ?? o.rejected_5m)) { sound.play("reject"); toast("Rejected message", `${o.rejected_5m - lastRejected} message(s) sent to the dead-letter topic.`, "critical"); }
  lastRejected = o.rejected_5m;
  insights(o);
}
function insights(o) {
  const out = [], m = machinesCache;
  if (o.seconds_since === null) out.push(["warn", "No readings yet. Start the stream with <code>make stream</code>, or load the seed with <code>make seed</code>."]);
  else if (o.seconds_since > 15) out.push(["bad", `The stream has been quiet for <b>${fmt(o.seconds_since)} s</b>. The simulator, Kafka or Spark has stopped.`]);
  else out.push(["good", `Stream healthy: <b>${fmt(o.readings_per_s, 1)}</b> readings a second, the replay is at <b>${(o.dataset_clock || "").slice(0, 10)}</b>.`]);
  const ab = m.filter((x) => x.status === "abnormal" && x.volt !== null), wa = m.filter((x) => x.status === "watch" && x.volt !== null);
  if (ab.length) { const worst = ab.reduce((a, b) => (+a.worst_z > +b.worst_z ? a : b)); out.push(["bad", `<b>${ab.length}</b> machine(s) far from their own normal. Worst: <b>machine ${worst.machine_id}</b> at z ${fmt(worst.worst_z, 1)}.`]); }
  else if (wa.length) out.push(["warn", `<b>${wa.length}</b> machine(s) on watch (z above 2). None abnormal.`]);
  else if (m.some((x) => x.worst_z !== null)) out.push(["good", "Every machine is within 2 standard deviations of its own history."]);
  const alerting = m.filter((x) => x.recent_alerts > 0);
  if (alerting.length) out.push(["warn", `Alerts in the last 2 minutes on machine(s) <b>${alerting.slice(0, 6).map((x) => x.machine_id).join(", ")}</b>${alerting.length > 6 ? "…" : ""}.`]);
  if (o.rejected_5m > 0) out.push(["bad", `<b>${fmt(o.rejected_5m)}</b> message(s) rejected in 5 minutes; the job kept running.`]);
  const inj = m.filter((x) => x.source === "injected");
  if (inj.length) out.push(["warn", `A fault is active on machine(s) <b>${inj.map((x) => x.machine_id).join(", ")}</b> (source = injected).`]);
  $("insights").innerHTML = out.map(([k, t]) => `<li class="${k}">${t}</li>`).join("");
}

/* ---------- alerts feed, rejects, scorecard, quality ---------- */
function renderAlerts(list) {
  const fresh = seenAlerts ? list.filter((a) => !seenAlerts.has(a.alert_id)) : [];
  $("feed").innerHTML = list.slice(0, 30).map((a) => `<li class="${fresh.includes(a) ? "fresh" : ""}" data-m="${a.machine_id}"><span class="when">${ago(a.created_at)} ago</span>
    <span>M${String(a.machine_id).padStart(3, "0")} · ${RULE[a.rule] || a.rule} <span class="muted mono">${fmt(a.value, 1)}</span></span><span class="sev ${a.severity}">${a.severity}</span></li>`).join("") || `<li class="muted">No alerts yet.</li>`;
  if (fresh.length) {
    const crit = fresh.find((a) => a.severity === "critical"); sound.play(crit ? "critical" : "warning");
    const a = crit || fresh[0];
    toast(a.severity === "critical" ? "Critical · 24-hour alert" : "Warning · extreme reading", `Machine ${a.machine_id}: ${RULE[a.rule] || a.rule} (${fmt(a.value, 1)} vs ${fmt(a.threshold, 0)})${fresh.length > 1 ? ` · +${fresh.length - 1} more` : ""}`, crit ? "critical" : "warning");
  }
  seenAlerts = new Set(list.map((a) => a.alert_id));
}
$("feed").addEventListener("click", (e) => { const li = e.target.closest("li[data-m]"); if (li) openDrawer(+li.dataset.m); });
function renderRejects(list) {
  $("rejects").innerHTML = list.map((r) => `<li><span class="r">${r.reason}</span> <span class="when">${ago(r.rejected_at)} ago</span><span class="pl">${r.payload.replace(/</g, "&lt;")}</span></li>`).join("") || `<li class="muted">Nothing rejected. Try a <b>Malformed</b> fault on a machine.</li>`;
}
function gauge(id, pct) { $(id).style.strokeDashoffset = 314 - (314 * Math.max(0, Math.min(100, +pct || 0))) / 100; }
function renderScore(s) {
  $("v_recall").textContent = s.pct_failures_warned === null ? "--" : `${fmt(s.pct_failures_warned, 1)}%`; gauge("g_recall", s.pct_failures_warned);
  $("d_recall").textContent = s.failures ? `${fmt(s.failures_warned)} of ${fmt(s.failures)} failures` : "needs finished days";
  $("v_prec").textContent = s.pct_alert_days_followed === null ? "--" : `${fmt(s.pct_alert_days_followed, 1)}%`; gauge("g_prec", s.pct_alert_days_followed);
  $("d_prec").textContent = s.alert_days ? `${fmt(s.alert_days_followed)} of ${fmt(s.alert_days)} alert days` : "";
}
function renderQuality(list) {
  $("checks").innerHTML = list.map((c) => `<div class="check ${+c.failed_rows === 0 ? "pass" : "fail"}" data-tip="${c.detail}"><span class="st">${+c.failed_rows === 0 ? "PASS" : "FAIL"}</span>${c.check_name.replaceAll("_", " ")}<span class="n">${fmt(c.failed_rows)}</span></div>`).join("");
}

/* ---------- machine drawer ---------- */
async function openDrawer(id) {
  openMachine = id; $("drawer").classList.add("open"); $("drawer").setAttribute("aria-hidden", "false");
  $("d_kicker").textContent = `Machine ${String(id).padStart(3, "0")}`; $("d_title").textContent = "Loading…";
  await refreshDrawer();
}
async function refreshDrawer() {
  if (!openMachine) return;
  const d = await api(`/api/machine/${openMachine}`); const i = d.info || {};
  $("d_title").textContent = `${(i.model || "").replace("model", "Model ")} · ${i.age_years ?? "--"} years old`;
  $("d_meta").innerHTML = [`Baseline ${i.baseline_days ?? "--"} days`, `normal volt ${i.volt_mean ?? "--"}`, `rotate ${i.rotate_mean ?? "--"}`, `pressure ${i.pressure_mean ?? "--"}`, `vibration ${i.vibration_mean ?? "--"}`].map((t) => `<span>${t}</span>`).join("");
  const R = d.readings || [], means = { volt: i.volt_mean, rotate: i.rotate_mean, pressure: i.pressure_mean, vibration: i.vibration_mean };
  const colors = { volt: "#FFB020", rotate: "#6CB6FF", pressure: "#C792EA", vibration: "#3DD68C" };
  for (const k of ["volt", "rotate", "pressure", "vibration"]) {
    const vals = R.map((r) => +r[k]); $(`c_${k}`).textContent = vals.length ? fmt(vals[vals.length - 1], 1) : "--";
    const mean = +means[k]; spark($(`ch_${k}`), vals, colors[k], { band: mean ? [mean * 0.92, mean * 1.08] : null });
  }
  const z = d.z || {};
  $("zbars").innerHTML = ["volt", "rotate", "pressure", "vibration"].map((k) => {
    const v = z[`${k}_z`]; if (v === undefined || v === null) return `<div class="zrow"><span>${k}</span><div class="ztrack"></div><span class="mono">--</span></div>`;
    const n = Math.max(-6, Math.min(6, +v)), w = (Math.abs(n) / 6) * 50, cls = Math.abs(n) > 3 ? "bad" : Math.abs(n) > 2 ? "watch" : "";
    return `<div class="zrow"><span>${k}</span><div class="ztrack"><div class="zfill ${cls}" style="left:${n < 0 ? 50 - w : 50}%;width:${w}%"></div></div><span class="mono">${fmt(v, 2)}</span></div>`;
  }).join("");
  $("d_alerts").innerHTML = (d.alerts || []).map((a) => `<li><span class="when">${ago(a.created_at)} ago</span><span>${RULE[a.rule] || a.rule} <span class="muted mono">${fmt(a.value, 1)}</span></span><span class="sev ${a.severity}">${a.severity}</span></li>`).join("") || `<li class="muted">No alerts for this machine.</li>`;
}
function closeDrawer() { openMachine = null; $("drawer").classList.remove("open"); $("drawer").setAttribute("aria-hidden", "true"); }
$("d_close").onclick = closeDrawer;
document.querySelectorAll("[data-fault]").forEach((b) => b.addEventListener("click", async () => {
  const type = b.dataset.fault; sound.play("click");
  const r = await api("/api/fault", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ machine: openMachine, type, seconds: 20 }) });
  if (r.error) toast("Could not inject", r.error, "critical");
  else toast(type === "clear" ? "Fault cleared" : `Fault injected: ${type}`, type === "clear" ? `Machine ${openMachine} is back to normal.` : `Machine ${openMachine}, for 20 seconds. Watch the grid and the alert feed.`, "info");
}));

/* ---------- keyboard, help ---------- */
const help = $("help");
$("helpBtn").onclick = () => (help.hidden = false); $("help_close").onclick = () => (help.hidden = true);
help.addEventListener("click", (e) => { if (e.target === help) help.hidden = true; });
$("soundBtn").onclick = () => sound.toggle();
document.addEventListener("keydown", (e) => {
  if (e.target.tagName === "INPUT") return;
  if (e.key === "m" || e.key === "M") sound.toggle();
  else if (e.key === "?") help.hidden = !help.hidden;
  else if (e.key === "Escape") { help.hidden = true; closeDrawer(); }
  else if (e.key === "/") { e.preventDefault(); const n = parseInt(prompt("Jump to machine (1-100):"), 10); if (n >= 1 && n <= 100) openDrawer(n); }
});

/* ---------- polling loop ---------- */
let tick = 0;
async function loop() {
  try {
    const [o, ms, al] = await Promise.all([api("/api/overview"), api("/api/machines"), api("/api/alerts")]);
    if (o.error) throw new Error(o.error);
    renderMachines(ms); renderOverview(o); renderAlerts(al);
    if (tick % 5 === 0) { const [s, q, r] = await Promise.all([api("/api/scorecard"), api("/api/quality"), api("/api/rejected")]); renderScore(s); renderQuality(q); renderRejects(r); }
    if (openMachine && tick % 2 === 0) refreshDrawer();
  } catch (err) { setStatus("offline", "Offline"); }
  tick++; setTimeout(loop, 2000);
}
loop();
setTimeout(() => { if (!localStorage.getItem("fs-welcomed")) { toast("Welcome to FactorySentinel", "Hover any <b>!</b> to learn what it means. Press <b>?</b> for help, <b>M</b> for sound.", "info"); try { localStorage.setItem("fs-welcomed", "1"); } catch (e) {} } }, 900);
// Deep link: http://localhost:8090/#m42 opens machine 42's drawer (handy in a demo, and for screenshots).
function openFromHash() { const m = /^#m(\d{1,3})$/.exec(location.hash); if (m && +m[1] >= 1 && +m[1] <= 100) openDrawer(+m[1]); }
window.addEventListener("hashchange", openFromHash); openFromHash();
