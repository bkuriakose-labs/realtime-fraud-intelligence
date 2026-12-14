// Investigation dashboard. Plain JavaScript, no build step: the API serves this folder.
// Data only ever reaches the page through textContent and attributes, never innerHTML.
"use strict";

const POLL_MS = 3000;
const MINUTES = 60;
const SVG = "http://www.w3.org/2000/svg";

const state = { status: "open", selected: null, threshold: null, alertsKey: "" };

// ---------- small helpers ----------

function h(tag, attrs = {}, ...children) {
  const el = document.createElement(tag);
  setAttrs(el, attrs);
  append(el, children);
  return el;
}

function s(tag, attrs = {}, ...children) {
  const el = document.createElementNS(SVG, tag);
  setAttrs(el, attrs);
  append(el, children);
  return el;
}

function setAttrs(el, attrs) {
  for (const [k, v] of Object.entries(attrs)) {
    if (v === null || v === undefined || v === false) continue;
    if (k === "text") el.textContent = v;
    else if (k === "class") el.setAttribute("class", v);
    else if (k.startsWith("on")) el.addEventListener(k.slice(2), v);
    else el.setAttribute(k, v === true ? "" : v);
  }
}

function append(el, children) {
  for (const c of children.flat()) {
    if (c === null || c === undefined || c === false) continue;
    el.append(c instanceof Node ? c : document.createTextNode(String(c)));
  }
}

async function api(path, options) {
  const res = await fetch(path, options);
  if (!res.ok) {
    const body = await res.json().catch(() => ({}));
    throw new Error(body.detail || `${res.status} ${res.statusText}`);
  }
  return res.json();
}

const count = new Intl.NumberFormat("en");
const compact = new Intl.NumberFormat("en", { notation: "compact", maximumFractionDigits: 1 });

function money(minor, currency) {
  if (minor === null || minor === undefined) return "–";
  const cur = currency || "EUR";
  let fmt;
  try {
    fmt = new Intl.NumberFormat("en", { style: "currency", currency: cur });
  } catch {
    return `${count.format(minor)} ${cur} (minor units)`;
  }
  const digits = fmt.resolvedOptions().maximumFractionDigits;
  return fmt.format(minor / 10 ** digits);
}

function when(iso, withDate = true) {
  if (!iso) return "–";
  const d = new Date(iso);
  const time = d.toLocaleTimeString("en-GB", { hour: "2-digit", minute: "2-digit", second: "2-digit" });
  if (!withDate) return time;
  return `${d.toLocaleDateString("en-GB", { day: "numeric", month: "short" })} ${time}`;
}

function ago(iso) {
  const sec = Math.max(0, Math.round((Date.now() - new Date(iso)) / 1000));
  if (sec < 60) return `${sec}s ago`;
  if (sec < 3600) return `${Math.round(sec / 60)} min ago`;
  return `${Math.round(sec / 3600)} h ago`;
}

const words = (code) => (code || "").replaceAll("_", " ");
const short = (id) => (id ? `${id.split("_")[0]}…${id.slice(-6)}` : "–");

const STATUS = {
  open: "Open",
  fraud: "Confirmed fraud",
  not_fraud: "False alarm",
};

function chip(outcome) {
  const key = outcome || "open";
  return h("span", { class: `chip ${key}`, text: STATUS[key] });
}

// ---------- tooltip ----------

const tip = document.getElementById("tooltip");

function showTip(event, lines) {
  tip.replaceChildren(...lines.map((l, i) => h(i ? "div" : "strong", { text: l })));
  tip.hidden = false;
  const r = event.target.getBoundingClientRect();
  const x = event.clientX ?? r.left + r.width / 2;
  const y = event.clientY ?? r.top;
  tip.style.left = `${Math.min(x + 12, window.innerWidth - tip.offsetWidth - 8)}px`;
  tip.style.top = `${Math.max(8, y - tip.offsetHeight - 10)}px`;
}

function hideTip() {
  tip.hidden = true;
}

function hoverable(el, lines) {
  el.setAttribute("tabindex", "0");
  el.setAttribute("aria-label", lines.join(", "));
  el.addEventListener("mousemove", (e) => showTip(e, lines));
  el.addEventListener("focus", (e) => showTip(e, lines));
  el.addEventListener("mouseleave", hideTip);
  el.addEventListener("blur", hideTip);
}

// ---------- overview: stat tiles and per-minute charts ----------

function tile(label, value, note) {
  return h("div", { class: "tile" },
    h("div", { class: "label", text: label }),
    h("div", { class: "value", text: value }),
    note ? h("div", { class: "note", text: note }) : null);
}

function renderTiles(st) {
  const ms = (v) => (v === null || v === undefined ? "–" : `${v.toFixed(1)} ms`);
  const rate = st.scored ? `${((100 * st.alerts) / st.scored).toFixed(2)}% of payments` : null;
  document.getElementById("tiles").replaceChildren(
    tile("Payments scored", compact.format(st.scored), `last ${st.minutes} minutes`),
    tile("Alerts", compact.format(st.alerts), rate),
    tile("Open alerts", compact.format(st.open), "waiting for an analyst"),
    tile("Confirmed fraud", compact.format(st.confirmed_fraud), "analyst verdicts"),
    tile("False alarms", compact.format(st.false_alarms), "analyst verdicts"),
    tile("Scoring time", ms(st.latency_p50), `median · p99 ${ms(st.latency_p99)}`),
  );
}

// One bucket per minute for the last hour, zero where nothing was scored.
function minutes(perMinute) {
  const byMinute = new Map(perMinute.map((r) => [new Date(r.minute).getTime(), r]));
  const now = new Date();
  now.setSeconds(0, 0);
  const out = [];
  for (let i = MINUTES - 1; i >= 0; i--) {
    const t = now.getTime() - i * 60000;
    const r = byMinute.get(t);
    out.push({ t, scored: r ? r.scored : 0, alerts: r ? r.alerts : 0 });
  }
  return out;
}

// Charts are drawn at their real on-screen width, so 11px text stays 11px.
function widthOf(el, fallback) {
  const w = el ? el.clientWidth : 0;
  return w > 200 ? Math.floor(w) : fallback;
}

const detailWidth = () => widthOf(document.getElementById("detail"), 600) - 32;

function niceMax(v) {
  if (v <= 4) return 4;
  const step = 10 ** Math.floor(Math.log10(v));
  for (const m of [1, 2, 2.5, 5, 10]) if (m * step >= v) return m * step;
  return 10 * step;
}

// Column path: 4px rounded data end at the top, square at the baseline.
function column(x, y, w, hgt) {
  const r = Math.min(4, w / 2, hgt);
  return `M${x},${y + hgt}V${y + r}Q${x},${y} ${x + r},${y}H${x + w - r}Q${x + w},${y} ${x + w},${y + r}V${y + hgt}Z`;
}

function columnChart(figId, data, key, unit) {
  const fig = document.getElementById(figId);
  const W = widthOf(fig.querySelector(".plot"), 560), H = 150, L = 40, R = 8, T = 8, B = 22;
  const pw = W - L - R, ph = H - T - B;
  const max = niceMax(Math.max(...data.map((d) => d[key]), 1));
  const band = pw / data.length;
  const bw = Math.min(24, Math.max(1, band - 2)); // 2px surface gap between columns
  const svg = s("svg", { viewBox: `0 0 ${W} ${H}`, width: W, height: H, role: "img",
    "aria-label": `${unit} per minute, last ${MINUTES} minutes` });

  for (const f of [0, 0.5, 1]) {
    const y = T + ph - f * ph;
    svg.append(s("line", { class: f ? "grid" : "axis", x1: L, x2: W - R, y1: y, y2: y }));
    svg.append(s("text", { x: L - 6, y: y + 4, "text-anchor": "end", text: count.format(max * f) }));
  }
  data.forEach((d, i) => {
    if (i % 15 === 0 || i === data.length - 1) {
      const label = i === data.length - 1 ? "now" : `−${MINUTES - 1 - i} min`;
      svg.append(s("text", { x: L + i * band + band / 2, y: H - 6, "text-anchor": "middle", text: label }));
    }
  });
  data.forEach((d, i) => {
    const x = L + i * band + (band - bw) / 2;
    const hgt = (d[key] / max) * ph;
    const g = s("g");
    const hit = s("rect", { class: "hit", x: L + i * band, y: T, width: band, height: ph });
    hoverable(hit, [when(new Date(d.t).toISOString(), false).slice(0, 5), `${count.format(d[key])} ${unit}`]);
    g.append(hit);
    if (hgt > 0) g.append(s("path", { class: "bar", d: column(x, T + ph - hgt, bw, hgt) }));
    svg.append(g);
  });
  fig.querySelector(".plot").replaceChildren(svg);

  const rows = data.filter((d) => d.scored || d.alerts).reverse();
  fig.querySelector(".tv").replaceChildren(table(
    [["Minute", ""], [unit[0].toUpperCase() + unit.slice(1), "num"]],
    rows.map((d) => [when(new Date(d.t).toISOString(), false).slice(0, 5), count.format(d[key])]),
  ));
}

async function refreshOverview() {
  const st = await api(`/v1/stats?minutes=${MINUTES}`);
  renderTiles(st);
  const data = minutes(st.per_minute);
  columnChart("chart-scored", data, "scored", "payments");
  columnChart("chart-alerts", data, "alerts", "alerts");
}

// ---------- alert queue ----------

async function refreshQueue() {
  const list = document.getElementById("alerts");
  const rows = await api(`/v1/alerts?status=${state.status}&limit=100`);
  const key = state.status + rows.map((r) => r.transaction_id + (r.outcome || "")).join();
  list.classList.remove("stale");
  if (key === state.alertsKey) {
    // Same alerts: only refresh the "x min ago" text.
    list.querySelectorAll("[data-time]").forEach((el) => (el.textContent = ago(el.dataset.time)));
    return;
  }
  state.alertsKey = key;
  if (!rows.length) {
    list.replaceChildren(h("li", { class: "empty", text: state.status === "open"
      ? "No open alerts. Payments the model sends for review appear here."
      : "Nothing here yet." }));
    return;
  }
  list.replaceChildren(...rows.map((r) => {
    const reason = r.top_reason ? r.top_reason.description : "No single strong reason";
    return h("li", {},
      h("a", { href: `#/alert/${encodeURIComponent(r.transaction_id)}`,
        "aria-current": String(r.transaction_id === state.selected) },
        h("span", { class: "amt", text: money(r.amount_minor, r.currency) }),
        h("span", { class: "score", text: `score ${r.score.toFixed(2)}` }),
        h("span", { class: "why", text: reason }),
        h("span", { class: "meta" },
          `${words(r.merchant_category) || "–"} · ${words(r.channel) || "–"} · `,
          h("span", { "data-time": r.scored_at, text: ago(r.scored_at) })),
        chip(r.outcome)));
  }));
}

function markSelected() {
  document.querySelectorAll("#alerts a").forEach((a) => {
    a.setAttribute("aria-current", String(a.getAttribute("href") === `#/alert/${encodeURIComponent(state.selected)}`));
  });
}

// ---------- alert detail ----------

function table(columns, rows, highlight) {
  return h("table", {},
    h("thead", {}, h("tr", {}, columns.map(([name, cls]) => h("th", { class: cls || null, text: name })))),
    h("tbody", {}, rows.map((cells, i) => h("tr", { class: highlight && highlight(i) ? "this" : null },
      cells.map((c, j) => h("td", { class: columns[j][1] || null }, c))))));
}

function section(title, ...body) {
  return h("section", {}, h("h3", { text: title }), ...body);
}

function scoreMeter(d) {
  const over = d.score >= d.threshold;
  const pct = (v) => `${Math.min(100, Math.max(0, v * 100)).toFixed(2)}%`;
  return section("Fraud score",
    h("div", { class: `meter${over ? " over" : ""}`, role: "meter", "aria-valuemin": "0",
      "aria-valuemax": "1", "aria-valuenow": d.score.toFixed(3),
      "aria-label": `Score ${d.score.toFixed(3)}, threshold ${d.threshold.toFixed(3)}` },
      h("div", { class: "fill", style: `width:${pct(d.score)}` }),
      h("div", { class: "mark", style: `left:${pct(d.threshold)}` },
        h("span", { text: `threshold ${d.threshold.toFixed(3)}` }))),
    h("div", { class: "meter-legend" },
      h("span", { text: `Score ${d.score.toFixed(3)} · ${over ? "above the threshold, sent for review" : "below the threshold, approved"}` }),
      h("span", { text: `model v${d.model_version}` })));
}

// Horizontal bars: how much each reason pushed the score up (log-odds). One series, one colour.
function reasonChart(reasons) {
  if (!reasons || !reasons.length) {
    return section("Why it was flagged", h("p", { class: "sub", text: "No single feature stood out." }));
  }
  const W = Math.min(detailWidth(), 820), rowH = 30, labelW = 340, R = 50;
  const H = reasons.length * rowH + 22;
  const max = niceMax(Math.max(...reasons.map((r) => r.impact)) * 1.05);
  const x = (v) => labelW + (v / max) * (W - labelW - R);
  const svg = s("svg", { viewBox: `0 0 ${W} ${H}`, width: W, height: H, role: "img",
    "aria-label": reasons.map((r) => `${r.description}: +${r.impact.toFixed(2)}`).join("; ") });
  for (const f of [0, 0.5, 1]) {
    svg.append(s("line", { class: f ? "grid" : "axis", x1: x(max * f), x2: x(max * f), y1: 0, y2: H - 18 }));
    svg.append(s("text", { x: x(max * f), y: H - 4, "text-anchor": "middle", text: (max * f).toFixed(1) }));
  }
  reasons.forEach((r, i) => {
    const y = i * rowH + 6;
    const bh = 16;
    const w = Math.max(2, x(r.impact) - x(0));
    const g = s("g");
    g.append(s("text", { x: labelW - 10, y: y + 12, "text-anchor": "end", class: "node-label", text: r.description }));
    g.append(s("path", { class: "bar",
      d: `M${x(0)},${y}H${x(0) + w - 4}Q${x(0) + w},${y} ${x(0) + w},${y + 4}V${y + bh - 4}Q${x(0) + w},${y + bh} ${x(0) + w - 4},${y + bh}H${x(0)}Z` }));
    g.append(s("text", { x: x(0) + w + 6, y: y + 12, text: `+${r.impact.toFixed(2)}` }));
    const hit = s("rect", { class: "hit", x: 0, y: y - 6, width: W, height: rowH });
    hoverable(hit, [r.description, `code ${r.code}`, `feature ${r.feature}`, `adds ${r.impact.toFixed(3)} to the log-odds`]);
    g.append(hit);
    svg.append(g);
  });
  return section("Why it was flagged",
    svg,
    h("p", { class: "sub", text: "Bar length: how much each signal raised the score (log-odds, from the model's own explanation)." }));
}

function verdictForm(d) {
  const note = h("textarea", { placeholder: "Note for the record (optional)", "aria-label": "Note" });
  note.value = d.note || "";
  const status = h("span", { class: "sub" });
  const send = async (outcome) => {
    buttons.forEach((b) => (b.disabled = true));
    try {
      await api(`/v1/alerts/${encodeURIComponent(d.transaction_id)}/review`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ outcome, note: note.value }),
      });
      state.alertsKey = "";
      await Promise.all([loadDetail(d.transaction_id), refreshQueue(), refreshOverview()]);
    } catch (e) {
      status.textContent = `Could not save: ${e.message}`;
      buttons.forEach((b) => (b.disabled = false));
    }
  };
  const buttons = [
    h("button", { class: "btn fraud", onclick: () => send("fraud") }, chip("fraud")),
    h("button", { class: "btn not_fraud", onclick: () => send("not_fraud") }, chip("not_fraud")),
  ];
  return section("Analyst verdict",
    h("div", { class: "verdict" },
      d.outcome
        ? h("p", {}, chip(d.outcome), ` recorded ${when(d.reviewed_at)}. You can change it below.`)
        : h("p", { class: "sub", text: "Is this fraud? Your verdict is stored with the decision and becomes a training label." }),
      note,
      h("div", { class: "buttons" }, ...buttons, status)));
}

// Who is connected: cards (left) and devices (right) seen together within 24 hours.
function linkGraph(links, d) {
  if (!links.length) {
    return section("Linked accounts", h("p", { class: "sub", text: "No device recorded for this card in the window." }));
  }
  const fold = (keyName) => {
    const m = new Map();
    for (const l of links) {
      const k = l[keyName];
      const n = m.get(k) || { id: k, payments: 0, review: false, fraud: false };
      n.payments += l.payments;
      n.review ||= l.any_review;
      n.fraud ||= l.confirmed_fraud;
      m.set(k, n);
    }
    return [...m.values()].sort((a, b) => b.payments - a.payments).slice(0, 14);
  };
  const cards = fold("card_id");
  const devices = fold("device_id");
  const rowH = 30, top = 14;
  const W = Math.min(detailWidth(), 820), H = top * 2 + Math.max(cards.length, devices.length) * rowH;
  const cx = Math.round(W * 0.36), dx = Math.round(W * 0.64);
  const ys = (list) => new Map(list.map((n, i) => [n.id, top + i * rowH + rowH / 2 +
    ((Math.max(cards.length, devices.length) - list.length) * rowH) / 2]));
  const cy = ys(cards), dy = ys(devices);
  const colour = (n) => (n.fraud ? "var(--critical)" : n.review ? "var(--serious)" : "var(--neutral-mark)");
  const word = (n) => (n.fraud ? "confirmed fraud" : n.review ? "alerted" : "no alert");
  const maxP = Math.max(...links.map((l) => l.payments));

  const svg = s("svg", { viewBox: `0 0 ${W} ${H}`, width: W, height: H, role: "img",
    "aria-label": `${cards.length} cards and ${devices.length} devices linked to this card` });
  for (const l of links) {
    if (!cy.has(l.card_id) || !dy.has(l.device_id)) continue;
    const y1 = cy.get(l.card_id), y2 = dy.get(l.device_id);
    svg.append(s("path", { class: "edge", "stroke-width": 1 + (3 * l.payments) / maxP,
      d: `M${cx},${y1}C${(cx + dx) / 2},${y1} ${(cx + dx) / 2},${y2} ${dx},${y2}` }));
  }
  const node = (n, x, y, side) => {
    const g = s("g");
    const isThis = n.id === d.card_id || n.id === d.device_id;
    if (isThis) g.append(s("circle", { cx: x, cy: y, r: 10, fill: "none", stroke: "var(--series-1)", "stroke-width": 2 }));
    g.append(s("circle", { cx: x, cy: y, r: 6, fill: colour(n), stroke: "var(--surface)", "stroke-width": 2 }));
    const tx = side === "left" ? x - 16 : x + 16;
    const anchor = side === "left" ? "end" : "start";
    g.append(s("text", { class: "node-label mono", x: tx, y: y - 1, "text-anchor": anchor,
      text: `${short(n.id)}${isThis ? " (this)" : ""}` }));
    g.append(s("text", { class: "node-sub", x: tx, y: y + 11, "text-anchor": anchor,
      text: `${n.payments} payment${n.payments === 1 ? "" : "s"} · ${word(n)}` }));
    const hit = s("rect", { class: "hit", x: side === "left" ? 0 : x - 12, y: y - rowH / 2,
      width: side === "left" ? x + 12 : W - x + 12, height: rowH });
    hoverable(hit, [n.id, `${n.payments} payments in the window`, word(n)]);
    g.append(hit);
    return g;
  };
  cards.forEach((n) => svg.append(node(n, cx, cy.get(n.id), "left")));
  devices.forEach((n) => svg.append(node(n, dx, dy.get(n.id), "right")));
  svg.append(s("text", { x: cx, y: 10, "text-anchor": "middle", text: "Cards" }));
  svg.append(s("text", { x: dx, y: 10, "text-anchor": "middle", text: "Devices" }));

  const key = (cls, colourVar, label) => h("span", { class: "key" },
    h("span", { class: "sw", style: `background:${colourVar}` }), label);
  return section("Linked accounts",
    h("p", { class: "sub", text: "Cards and devices used together with this card, from 24 hours before the payment to 1 hour after. Line width: number of payments." }),
    svg,
    h("div", { class: "links-legend" },
      key("", "var(--critical)", "× Confirmed fraud"),
      key("", "var(--serious)", "! Alerted, not yet confirmed"),
      key("", "var(--neutral-mark)", "No alert"),
      h("span", { class: "key" }, h("span", { class: "sw", style: "border:2px solid var(--series-1)" }), "This payment's card or device")),
    h("details", { class: "table-view" }, h("summary", { text: "Show as table" }),
      h("div", { class: "tv" }, table(
        [["Card", ""], ["Device", ""], ["Payments", "num"], ["Highest score", "num"], ["Status", ""]],
        links.map((l) => [h("span", { class: "mono", text: l.card_id }), h("span", { class: "mono", text: l.device_id }),
          count.format(l.payments), l.max_score.toFixed(3),
          l.confirmed_fraud ? "confirmed fraud" : l.any_review ? "alerted" : "no alert"])))));
}

function activity(title, rows, d) {
  if (!rows.length) return section(title, h("p", { class: "sub", text: "No other payments in the window." }));
  return section(title, h("div", { class: "scroll" }, table(
    [["Time", ""], ["Amount", "num"], ["Merchant", ""], ["IP country", ""], ["Score", "num"], ["Decision", ""]],
    rows.map((r) => [when(r.event_time), money(r.amount_minor, r.currency), words(r.merchant_category) || "–",
      r.ip_country || "–", r.score.toFixed(3), r.decision]),
    (i) => rows[i].transaction_id === d.transaction_id)));
}

function featuresTable(features) {
  const rows = Object.entries(features || {}).sort(([a], [b]) => a.localeCompare(b));
  return h("details", { class: "table-view" }, h("summary", { text: `All ${rows.length} model inputs` }),
    h("div", { class: "tv" }, table([["Feature", ""], ["Value", "num"]],
      rows.map(([k, v]) => [h("span", { class: "mono", text: k }),
        typeof v === "number" ? (Number.isInteger(v) ? count.format(v) : v.toFixed(3)) : String(v)]))));
}

function renderDetail(data) {
  const d = data.decision;
  const p = d.payment || {};
  const fact = (label, value, mono) => h("div", {}, h("dt", { text: label }),
    h("dd", { class: mono ? "mono" : null, text: value ?? "–" }));
  const head = h("div", { class: "d-head" },
    h("div", {},
      h("div", { class: "amount", text: money(d.amount_minor, p.currency) }),
      h("div", { class: "sub", text: `${words(p.merchant_category) || "unknown merchant"} · ${words(p.channel) || "–"} · ${when(d.event_time)}` })),
    chip(d.outcome));
  const facts = h("dl", { class: "facts" },
    fact("Transaction", d.transaction_id, true),
    fact("Card", d.card_id, true),
    fact("Device", d.device_id, true),
    fact("Customer", d.customer_id, true),
    fact("Merchant country", p.merchant_country),
    fact("IP country", p.ip_country),
    fact("Scored", `${when(d.scored_at)} · ${d.latency_ms.toFixed(1)} ms`),
    fact("Merchant", p.merchant_id, true));
  document.getElementById("detail").replaceChildren(
    head, facts,
    h("div", { class: "grid-2" }, scoreMeter(d), verdictForm(d)),
    reasonChart(d.reasons),
    linkGraph(data.links, d),
    h("div", { class: "grid-2" },
      activity("This card's payments", data.card_activity, d),
      activity("This device's payments", data.device_activity, d)),
    featuresTable(d.features));
}

async function loadDetail(id) {
  const box = document.getElementById("detail");
  box.classList.add("stale");
  try {
    const data = await api(`/v1/alerts/${encodeURIComponent(id)}`);
    if (state.selected !== id) return; // the analyst has moved on
    renderDetail(data);
  } catch (e) {
    box.replaceChildren(h("p", { class: "empty", text: `Could not load this alert: ${e.message}` }));
  } finally {
    box.classList.remove("stale");
  }
}

// ---------- routing, polling, start ----------

function route() {
  const m = location.hash.match(/^#\/alert\/(.+)$/);
  const id = m ? decodeURIComponent(m[1]) : null;
  if (id === state.selected) return;
  state.selected = id;
  markSelected();
  if (id) loadDetail(id);
  else document.getElementById("detail").replaceChildren(
    h("p", { class: "empty", text: "Pick an alert on the left to see why it was flagged." }));
}

function setLive(ok, message) {
  const live = document.getElementById("live");
  live.className = `live ${ok ? "on" : "off"}`;
  document.getElementById("live-text").textContent = message;
}

async function tick() {
  try {
    await Promise.all([refreshOverview(), refreshQueue()]);
    setLive(true, `Live · updated ${when(new Date().toISOString(), false)}`);
  } catch (e) {
    document.getElementById("alerts").classList.add("stale");
    setLive(false, `Not updating: ${e.message}`);
  } finally {
    setTimeout(tick, POLL_MS);
  }
}

document.querySelectorAll(".tabs button").forEach((b) => b.addEventListener("click", () => {
  state.status = b.dataset.status;
  document.querySelectorAll(".tabs button").forEach((x) => x.setAttribute("aria-selected", String(x === b)));
  document.getElementById("alerts").classList.add("stale");
  refreshQueue().catch(() => {});
}));

window.addEventListener("hashchange", route);

api("/v1/model").then((m) => {
  state.threshold = m.threshold;
  document.getElementById("model").textContent =
    `Model v${m.version} · alert threshold ${m.threshold.toFixed(3)}`;
}).catch(() => {});

route();
tick();
