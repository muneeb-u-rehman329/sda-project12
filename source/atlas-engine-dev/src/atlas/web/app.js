"use strict";

const $ = (id) => document.getElementById(id);
const API = "/api/atlas/v1";
const SVG_NS = "http://www.w3.org/2000/svg";
const PALETTE = ["#174b35", "#3b8264", "#74a98c", "#c28222", "#3d6d8f", "#8a5670", "#597366"];
const TYPES = ["int64", "utf8", "double", "boolean", "date", "timestamp_utc"];

let session = null;
let mode = "global"; // "global" | "table"
let globalView = "overview"; // overview | catalog | governance | storage
let govSubTab = "quality"; // quality | policies | lineage | erasure | cost
let analyticsDays = 30;
let dsList = [];
let allTables = [];
let ds = null;
let tid = null;
let info = null;
let tab = "browse";
let selectedRevision = null;
let offset = 0;
let viewSpec = null;

// Formatters
const fmt = (n) => Number(n || 0).toLocaleString("en-US");
const fmtCompact = (n) => {
  const v = Number(n || 0);
  if (v >= 1e9) return (v / 1e9).toFixed(2) + "B";
  if (v >= 1e6) return (v / 1e6).toFixed(2) + "M";
  if (v >= 1e3) return (v / 1e3).toFixed(1) + "K";
  return fmt(v);
};
const fmtBytes = (b) => {
  const v = Number(b || 0);
  if (v >= 1024 ** 3) return (v / 1024 ** 3).toFixed(2) + " GiB";
  if (v >= 1024 ** 2) return (v / 1024 ** 2).toFixed(2) + " MiB";
  if (v >= 1024) return (v / 1024).toFixed(1) + " KiB";
  return fmt(v) + " B";
};
const fmtUsd = (n) => {
  const v = Number(n || 0);
  if (v === 0) return "$0.00";
  if (v < 0.01) return "$" + v.toFixed(5);
  return "$" + v.toFixed(4);
};
const fmtTime = (t) => (t ? new Date(t).toLocaleString() : "—");
const fmtDate = (t) => (t ? new Date(t).toLocaleDateString(undefined, { month: "short", day: "numeric" }) : "—");

// DOM helpers
function el(tag, text, cls) {
  const n = document.createElement(tag);
  if (text !== undefined && text !== null) n.textContent = String(text);
  if (cls) n.className = cls;
  return n;
}
function svgEl(tag, attrs = {}, text) {
  const n = document.createElementNS(SVG_NS, tag);
  for (const [k, v] of Object.entries(attrs)) n.setAttribute(k, String(v));
  if (text !== undefined) n.textContent = String(text);
  return n;
}
function add(p, ...children) {
  p.append(...children.filter((c) => c !== null && c !== undefined));
  return p;
}
function setChildren(node, ...children) {
  if (!node) return;
  node.replaceChildren(...children.filter((c) => c !== null && c !== undefined));
}
function button(text, fn, cls = "") {
  const b = el("button", text, cls);
  b.type = "button";
  b.onclick = () => run(fn, b);
  return b;
}
function input(id, type = "text", value = "") {
  const x = el("input");
  if (id) x.id = id;
  x.type = type;
  x.value = value;
  return x;
}
function select(id, options) {
  const s = el("select");
  if (id) s.id = id;
  for (const o of options) {
    const x = el("option", typeof o === "string" ? o : o.label);
    x.value = typeof o === "string" ? o : o.value;
    s.append(x);
  }
  return s;
}
function label(t, x) {
  return add(el("label", t), x);
}
function badge(text, cls = "") {
  return el("span", text, "badge" + (cls ? " " + cls : ""));
}
function dataTable(headers, rows) {
  const t = el("table");
  const h = el("thead");
  const b = el("tbody");
  h.append(add(el("tr"), ...headers.map((x) => el("th", x))));
  for (const row of rows) {
    b.append(
      add(
        el("tr"),
        ...row.map((x) => {
          const td = el("td");
          if (x instanceof Node) td.append(x);
          else td.textContent = x === null || x === undefined ? "NULL" : String(x);
          return td;
        })
      )
    );
  }
  t.append(h, b);
  return add(el("div", undefined, "table-wrap"), t);
}
function card(title, desc, extra) {
  const c = el("section", undefined, "panel-card");
  if (title || extra) {
    const head = el("div", undefined, "card-head");
    const left = el("div");
    if (title) left.append(el("h2", title));
    if (desc) left.append(el("p", desc));
    head.append(left);
    if (extra) head.append(extra);
    c.append(head);
  }
  return c;
}
function kpiTile(title, value, sub, cls = "") {
  const a = el("article", undefined, "kpi-tile" + (cls ? " " + cls : ""));
  a.append(el("p", title), el("strong", value));
  if (sub) a.append(el("span", sub.text || sub, "kpi-sub" + (sub.cls ? " " + sub.cls : "")));
  return a;
}
function emptyState(title, desc) {
  return add(el("div", undefined, "empty-state"), el("strong", title), el("span", desc));
}
function status(t, error = false) {
  const node = $("status");
  if (!node) return;
  node.textContent = t;
  node.className = error ? "error" : "";
}
function nonce() {
  return crypto.randomUUID();
}
function editable() {
  return session?.role === "editor";
}

// Tooltip
function showTip(evt, htmlText) {
  const tip = $("tooltip");
  if (!tip) return;
  tip.textContent = htmlText;
  tip.hidden = false;
  const x = Math.min(window.innerWidth - 270, evt.clientX + 12);
  const y = Math.max(10, evt.clientY - 38);
  tip.style.left = x + "px";
  tip.style.top = y + "px";
}
function hideTip() {
  const tip = $("tooltip");
  if (tip) tip.hidden = true;
}

// API
async function api(path, body) {
  const headers = {};
  if (body !== undefined) {
    headers["Content-Type"] = "application/json";
    if (session) headers["X-Atlas-CSRF"] = session.csrf;
  }
  const r = await fetch(API + path, {
    method: body === undefined ? "GET" : "POST",
    headers,
    body: body === undefined ? undefined : JSON.stringify(body),
    credentials: "same-origin",
  });
  let x;
  try {
    x = await r.json();
  } catch {
    x = { error: "Unexpected response (" + r.status + ")" };
  }
  if (!r.ok) {
    if (r.status === 401 && session) {
      session = null;
      showLogin();
    }
    throw Error(x.error || "Request failed (" + r.status + ")");
  }
  return x;
}
async function run(fn, b) {
  if (b) b.disabled = true;
  try {
    await fn();
  } catch (e) {
    status(e.message, true);
  } finally {
    if (b) b.disabled = false;
  }
}

// Modal
function modal(title, fields, submit, action = "Save") {
  $("modal-title").textContent = title;
  setChildren($("modal-body"), ...fields);
  $("modal-error").textContent = "";
  $("modal-submit").textContent = action;
  $("modal-form").onsubmit = async (e) => {
    e.preventDefault();
    $("modal-submit").disabled = true;
    try {
      await submit();
      $("modal").close();
    } catch (err) {
      $("modal-error").textContent = err.message;
    } finally {
      $("modal-submit").disabled = false;
    }
  };
  $("modal").showModal();
}
$("modal-close").onclick = () => $("modal").close();
$("modal-cancel").onclick = () => $("modal").close();

// Mobile sidebar toggle
$("mobile-menu").onclick = () => $("sidebar").classList.toggle("open");
function closeMobileMenu() {
  $("sidebar").classList.remove("open");
}

// ===== SVG Chart Builders =====

function svgAreaChart(points, { height = 210, valueFmt = fmtCompact, color = "#174b35", fill = "rgba(23,75,53,0.12)" } = {}) {
  if (!points || !points.length) return emptyState("No time-series data yet", "Points appear as queries or commits are recorded.");
  const W = 620, H = height, padL = 56, padR = 16, padT = 18, padB = 30;
  const maxV = Math.max(...points.map((p) => Number(p.value || 0)), 1);
  const niceMax = maxV * 1.12;
  const innerW = W - padL - padR;
  const innerH = H - padT - padB;
  const xAt = (i) => padL + (points.length === 1 ? innerW / 2 : (i / (points.length - 1)) * innerW);
  const yAt = (v) => padT + innerH - (Number(v || 0) / niceMax) * innerH;

  const svg = svgEl("svg", { viewBox: `0 0 ${W} ${H}`, class: "chart-svg", role: "img" });
  // Gridlines
  for (let g = 0; g <= 4; g++) {
    const val = (niceMax * g) / 4;
    const y = yAt(val);
    svg.append(svgEl("line", { x1: padL, y1: y, x2: W - padR, y2: y, stroke: "rgba(20,33,27,0.08)", "stroke-dasharray": g === 0 ? "" : "3,3" }));
    svg.append(svgEl("text", { x: padL - 8, y: y + 4, "text-anchor": "end", fill: "#68766d", "font-size": 10.5 }, valueFmt(val)));
  }
  // Path
  const coords = points.map((p, i) => [xAt(i), yAt(p.value)]);
  const lineD = coords.map(([x, y], i) => (i === 0 ? "M" : "L") + x.toFixed(1) + " " + y.toFixed(1)).join(" ");
  const areaD = lineD + ` L${coords[coords.length - 1][0].toFixed(1)} ${(padT + innerH).toFixed(1)} L${coords[0][0].toFixed(1)} ${(padT + innerH).toFixed(1)} Z`;
  if (coords.length > 1) {
    svg.append(svgEl("path", { d: areaD, fill }));
    svg.append(svgEl("path", { d: lineD, fill: "none", stroke: color, "stroke-width": 2.2, "stroke-linejoin": "round", "stroke-linecap": "round" }));
  }
  // X labels (up to 6 evenly spaced)
  const step = Math.max(1, Math.ceil(points.length / 6));
  points.forEach((p, i) => {
    const [x, y] = coords[i];
    if (i % step === 0 || i === points.length - 1) {
      svg.append(svgEl("text", { x, y: H - 8, "text-anchor": "middle", fill: "#68766d", "font-size": 10.5 }, p.label));
    }
    const dot = svgEl("circle", { cx: x, cy: y, r: points.length > 24 ? 3 : 4, fill: "#fff", stroke: color, "stroke-width": 2, style: "cursor:pointer" });
    dot.addEventListener("mousemove", (e) => showTip(e, p.tip || `${p.label}: ${valueFmt(p.value)}`));
    dot.addEventListener("mouseleave", hideTip);
    svg.append(dot);
  });
  return svg;
}

function svgBarChart(items, { height = 240, valueFmt = fmtCompact, color = "#174b35" } = {}) {
  if (!items || !items.length) return emptyState("No chart data", "Run a query or select another dimension.");
  const shown = items.slice(0, 12);
  const needsRotate = shown.length > 6 || shown.some((d) => String(d.label || "").length > 8);
  const W = 620, H = needsRotate ? height + 24 : height, padL = 52, padR = 16, padT = 20, padB = needsRotate ? 68 : 40;
  const maxV = Math.max(...shown.map((d) => Number(d.value || 0)), 1) * 1.12;
  const innerW = W - padL - padR;
  const innerH = H - padT - padB;
  const slot = innerW / shown.length;
  const barW = Math.min(44, Math.max(12, slot * 0.62));
  const svg = svgEl("svg", { viewBox: `0 0 ${W} ${H}`, class: "chart-svg", role: "img" });

  for (let g = 0; g <= 4; g++) {
    const val = (maxV * g) / 4;
    const y = padT + innerH - (val / maxV) * innerH;
    svg.append(svgEl("line", { x1: padL, y1: y, x2: W - padR, y2: y, stroke: "rgba(20,33,27,0.08)", "stroke-dasharray": g === 0 ? "" : "3,3" }));
    svg.append(svgEl("text", { x: padL - 7, y: y + 4, "text-anchor": "end", fill: "#68766d", "font-size": 10.5 }, valueFmt(val)));
  }
  shown.forEach((d, i) => {
    const h = Math.max(2, (Number(d.value || 0) / maxV) * innerH);
    const x = padL + i * slot + (slot - barW) / 2;
    const y = padT + innerH - h;
    const barColor = d.color || (typeof color === "function" ? color(i) : color);
    const rect = svgEl("rect", { x, y, width: barW, height: h, rx: 4, fill: barColor, style: "cursor:pointer" });
    rect.addEventListener("mousemove", (e) => showTip(e, d.tip || `${d.label}: ${valueFmt(d.value)}`));
    rect.addEventListener("mouseleave", hideTip);
    svg.append(rect);
    const lbl = String(d.label || "Other");
    const shortLbl = lbl.length > 14 ? lbl.slice(0, 13) + "…" : lbl;
    const cx = x + barW / 2;
    if (needsRotate) {
      svg.append(svgEl("text", { x: cx + 2, y: padT + innerH + 14, "text-anchor": "end", fill: "#415147", "font-size": 10, transform: `rotate(-35 ${cx + 2} ${padT + innerH + 14})` }, shortLbl));
    } else {
      svg.append(svgEl("text", { x: cx, y: H - 14, "text-anchor": "middle", fill: "#415147", "font-size": 10.5 }, shortLbl));
    }
  });
  return svg;
}

function svgDonutChart(segments, { centerLabel = "", centerSub = "", valueFmt = fmtCompact } = {}) {
  const valid = (segments || []).filter((s) => Number(s.value || 0) > 0);
  if (!valid.length) return emptyState("No distribution data", "Values will render when records exist.");
  const total = valid.reduce((a, b) => a + Number(b.value), 0) || 1;
  const r = 60, cx = 82, cy = 82, circ = 2 * Math.PI * r;
  const svg = svgEl("svg", { viewBox: "0 0 164 164", role: "img" });
  svg.append(svgEl("circle", { cx, cy, r, fill: "none", stroke: "#eef1eb", "stroke-width": 20 }));
  let offsetLen = 0;
  valid.forEach((s, i) => {
    const val = Number(s.value);
    const len = (val / total) * circ;
    const c = s.color || PALETTE[i % PALETTE.length];
    const seg = svgEl("circle", {
      cx, cy, r, fill: "none", stroke: c, "stroke-width": 20,
      "stroke-dasharray": `${len} ${circ - len}`,
      "stroke-dashoffset": -offsetLen,
      transform: `rotate(-90 ${cx} ${cy})`,
      style: "cursor:pointer",
    });
    seg.addEventListener("mousemove", (e) => showTip(e, `${s.label}: ${valueFmt(val)} (${((val / total) * 100).toFixed(1)}%)`));
    seg.addEventListener("mouseleave", hideTip);
    svg.append(seg);
    offsetLen += len;
  });
  svg.append(svgEl("text", { x: cx, y: cy - 1, "text-anchor": "middle", fill: "#14211b", "font-size": 17, "font-weight": 680 }, centerLabel || valueFmt(total)));
  if (centerSub) svg.append(svgEl("text", { x: cx, y: cy + 16, "text-anchor": "middle", fill: "#68766d", "font-size": 10.5 }, centerSub));

  const list = el("div", undefined, "donut-list");
  valid.forEach((s, i) => {
    const c = s.color || PALETTE[i % PALETTE.length];
    const pct = ((Number(s.value) / total) * 100).toFixed(1) + "%";
    list.append(
      add(
        el("div", undefined, "donut-row"),
        add(el("div", undefined, "donut-label"), Object.assign(el("span", undefined, "legend-swatch"), { style: "background:" + c }), el("span", s.label)),
        el("span", valueFmt(s.value) + " · " + pct, "donut-val")
      )
    );
  });
  return add(el("div", undefined, "donut-wrap"), svg, list);
}

function hBarList(items, { valueFmt = fmtCompact, color = "#174b35" } = {}) {
  if (!items || !items.length) return emptyState("No items yet", "Data will populate automatically.");
  const max = Math.max(...items.map((x) => Number(x.value || 0)), 1);
  const wrap = el("div", undefined, "hbar-list");
  items.forEach((it, i) => {
    const pct = Math.max(2, (Number(it.value || 0) / max) * 100);
    const fill = el("div", undefined, "hbar-fill");
    fill.style.width = pct.toFixed(1) + "%";
    fill.style.background = it.color || (typeof color === "function" ? color(i) : color);
    const track = add(el("div", undefined, "hbar-track"), fill);
    wrap.append(add(el("div", undefined, "hbar-row"), add(el("div", undefined, "hbar-meta"), el("span", it.label), el("strong", it.display || valueFmt(it.value))), track));
  });
  return wrap;
}

function svgLineageGraph(edges, onSelectTable) {
  if (!edges || !edges.length) return emptyState("No lineage edges declared", "Add a source-to-target lineage edge to visualize dependencies and impact.");
  const nodesMap = new Map();
  const inDeg = new Map();
  const adj = new Map();
  edges.forEach((e) => {
    nodesMap.set(String(e.source_table_id), { id: String(e.source_table_id), name: e.source_table_name });
    nodesMap.set(String(e.target_table_id), { id: String(e.target_table_id), name: e.target_table_name });
    if (!inDeg.has(String(e.source_table_id))) inDeg.set(String(e.source_table_id), 0);
    inDeg.set(String(e.target_table_id), (inDeg.get(String(e.target_table_id)) || 0) + 1);
    const arr = adj.get(String(e.source_table_id)) || [];
    arr.push(String(e.target_table_id));
    adj.set(String(e.source_table_id), arr);
  });
  // Topological column layout
  const depth = new Map();
  const q = [...nodesMap.keys()].filter((id) => (inDeg.get(id) || 0) === 0);
  q.forEach((id) => depth.set(id, 0));
  let guard = 0;
  while (q.length && guard++ < 500) {
    const u = q.shift();
    for (const v of adj.get(u) || []) {
      const next = (depth.get(u) || 0) + 1;
      if ((depth.get(v) ?? -1) < next) {
        depth.set(v, next);
        q.push(v);
      }
    }
  }
  const cols = new Map();
  for (const id of nodesMap.keys()) {
    const d = depth.get(id) || 0;
    const arr = cols.get(d) || [];
    arr.push(id);
    cols.set(d, arr);
  }
  const nodeW = 166, nodeH = 48, gapX = 64, gapY = 26, pad = 20;
  const maxCol = Math.max(...cols.keys(), 0);
  const maxRows = Math.max(...[...cols.values()].map((a) => a.length), 1);
  const W = pad * 2 + (maxCol + 1) * nodeW + maxCol * gapX;
  const H = pad * 2 + maxRows * nodeH + (maxRows - 1) * gapY;

  const pos = new Map();
  for (const [d, ids] of cols.entries()) {
    const totalH = ids.length * nodeH + (ids.length - 1) * gapY;
    const startY = (H - totalH) / 2;
    ids.forEach((id, idx) => {
      pos.set(id, { x: pad + d * (nodeW + gapX), y: startY + idx * (nodeH + gapY) });
    });
  }
  const svg = svgEl("svg", { viewBox: `0 0 ${W} ${H}`, class: "chart-svg", style: `min-width:${Math.min(W, 640)}px` });
  const defs = svgEl("defs");
  const marker = svgEl("marker", { id: "arrow", viewBox: "0 0 10 10", refX: 9, refY: 5, markerWidth: 6, markerHeight: 6, orient: "auto-start-reverse" });
  marker.append(svgEl("path", { d: "M 0 0 L 10 5 L 0 10 z", fill: "#3b8264" }));
  defs.append(marker);
  svg.append(defs);

  edges.forEach((e) => {
    const s = pos.get(String(e.source_table_id));
    const t = pos.get(String(e.target_table_id));
    if (!s || !t) return;
    const x1 = s.x + nodeW, y1 = s.y + nodeH / 2, x2 = t.x - 2, y2 = t.y + nodeH / 2;
    const mx = (x1 + x2) / 2;
    const path = svgEl("path", {
      d: `M${x1},${y1} C${mx},${y1} ${mx},${y2} ${x2},${y2}`,
      fill: "none", stroke: "#3b8264", "stroke-width": 1.8, "marker-end": "url(#arrow)",
    });
    const mCount = (e.field_mapping || []).length;
    path.addEventListener("mousemove", (ev) => showTip(ev, `${e.source_table_name} → ${e.target_table_name} (${mCount} mapped field${mCount === 1 ? "" : "s"})`));
    path.addEventListener("mouseleave", hideTip);
    svg.append(path);
  });

  for (const [id, node] of nodesMap.entries()) {
    const p = pos.get(id);
    const g = svgEl("g", { class: "lineage-node" + (String(tid) === id ? " selected" : "") });
    g.append(svgEl("rect", { x: p.x, y: p.y, width: nodeW, height: nodeH, rx: 10 }));
    const name = node.name.length > 20 ? node.name.slice(0, 19) + "…" : node.name;
    g.append(svgEl("text", { x: p.x + 12, y: p.y + 21, fill: "#14211b", "font-size": 12, "font-weight": 620 }, name));
    g.append(svgEl("text", { x: p.x + 12, y: p.y + 36, fill: "#68766d", "font-size": 10 }, "ATF-1 Table"));
    if (onSelectTable) g.addEventListener("click", () => run(() => onSelectTable(id)));
    svg.append(g);
  }
  return add(el("div", undefined, "lineage-stage"), svg);
}

// ===== Auth & Bootstrap =====

function showLogin() {
  $("workspace").hidden = true;
  $("login").hidden = false;
  $("code").value = "";
}

$("login-form").onsubmit = async (e) => {
  e.preventDefault();
  $("login-error").textContent = "";
  try {
    session = await api("/login", { username: $("username").value.trim(), access_code: $("code").value });
    $("code").value = "";
    await start();
  } catch (err) {
    $("login-error").textContent = err.message;
  }
};

if ($("toggle-pw")) {
  $("toggle-pw").onclick = () => {
    const inp = $("code");
    const show = inp.type === "password";
    inp.type = show ? "text" : "password";
    $("toggle-pw").textContent = show ? "Hide" : "Show";
  };
}

$("logout").onclick = () =>
  run(async () => {
    await api("/logout", {});
    session = null;
    ds = tid = info = null;
    showLogin();
  });

$("refresh-btn").onclick = () =>
  run(async () => {
    await loadCatalogSidebar();
    await renderActive();
    status("Workspace refreshed");
  });

async function start() {
  $("login").hidden = true;
  $("workspace").hidden = false;
  $("account").textContent = session.username;
  $("account-role").textContent = session.role + " access";
  $("account-initial").textContent = (session.username || "A")[0].toUpperCase();
  $("new-dataset").hidden = !editable();
  $("new-table").hidden = !editable();
  $("upload").hidden = !editable();
  $("cdc-ingest").hidden = !editable();
  ds = null;
  tid = null;
  mode = "global";
  globalView = "overview";
  await loadCatalogSidebar();
  await renderActive();
}

async function loadCatalogSidebar() {
  dsList = await api("/datasets");
  const catRes = await api("/catalog/search");
  allTables = catRes.results || [];
  renderSidebarDatasets();
  renderSidebarTables();
}

function renderSidebarDatasets() {
  const host = $("datasets");
  setChildren(host);
  for (const d of dsList) {
    const dTables = allTables.filter((t) => t.dataset_id === d.id);
    const b = button(d.name, async () => {
      ds = d;
      closeMobileMenu();
      if (dTables.length) {
        await openTableById(dTables[0].table_id, "browse");
      } else {
        tid = null;
        mode = "empty_dataset";
        renderSidebarDatasets();
        renderSidebarTables();
        updateGlobalNavActive();
        $("table-view").hidden = true;
        $("global-view").hidden = false;
        $("crumb").textContent = d.name + " / No tables yet";
        setChildren(
          $("global-view"),
          card(
            d.name,
            "This dataset has no tables yet.",
            editable() ? button("Create first table", openNewTableModal, "primary") : null
          )
        );
      }
    }, "side-entry" + (mode !== "global" && ds?.id === d.id ? " active" : ""));
    if (dTables.length) b.append(el("span", dTables.length, "side-meta"));
    host.append(b);
  }
}

function renderSidebarTables() {
  const host = $("tables");
  setChildren(host);
  const visible = mode !== "global" && ds ? allTables.filter((t) => t.dataset_id === ds.id) : allTables;
  for (const t of visible) {
    const b = button(t.table_name, async () => {
      await openTableById(t.table_id);
      closeMobileMenu();
    }, "side-entry" + (mode === "table" && tid === t.table_id ? " active" : ""));
    b.append(el("span", fmtCompact(t.row_count), "side-meta"));
    host.append(b);
  }
}

async function openTableById(tableId, targetTab = "browse") {
  const meta = allTables.find((t) => t.table_id === tableId);
  if (meta) {
    ds = dsList.find((d) => d.id === meta.dataset_id) || ds;
  }
  tid = tableId;
  mode = "table";
  tab = targetTab;
  selectedRevision = null;
  offset = 0;
  viewSpec = null;
  renderSidebarDatasets();
  renderSidebarTables();
  updateGlobalNavActive();
  await renderActive();
}

function updateGlobalNavActive() {
  for (const b of $("global-nav").querySelectorAll("button")) {
    b.classList.toggle("active", mode === "global" && b.dataset.view === globalView);
  }
}

for (const b of $("global-nav").querySelectorAll("button")) {
  b.onclick = () =>
    run(async () => {
      mode = "global";
      globalView = b.dataset.view;
      ds = null;
      tid = null;
      updateGlobalNavActive();
      renderSidebarDatasets();
      renderSidebarTables();
      closeMobileMenu();
      await renderActive();
    });
}

for (const b of $("tabs").querySelectorAll("button")) {
  b.onclick = () =>
    run(async () => {
      tab = b.dataset.tab;
      await renderTableTab();
    });
}

async function renderActive() {
  updateGlobalNavActive();
  if (mode === "global") {
    $("table-view").hidden = true;
    $("global-view").hidden = false;
    const labels = {
      overview: "Platform / Analytics & Overview",
      catalog: "Platform / Data Catalog",
      governance: "Platform / Governance Hub",
      storage: "Platform / Scale & Storage",
      lab: "Platform / DuckDB Lab & Health",
    };
    $("crumb").textContent = labels[globalView] || "Platform";
    setChildren($("global-view"), el("div", "Loading workspace data…", "loading-pulse"));
    if (globalView === "overview") await renderGlobalOverview();
    else if (globalView === "catalog") await renderGlobalCatalog();
    else if (globalView === "governance") await renderGlobalGovernance();
    else if (globalView === "storage") await renderGlobalStorage();
    else if (globalView === "lab") await renderGlobalLab();
  } else {
    $("global-view").hidden = true;
    $("table-view").hidden = false;
    await refreshTable();
  }
}

// ===== Global View 1: Analytics & Overview =====

async function renderGlobalOverview() {
  const [data, health] = await Promise.all([
    api("/analytics/overview?days=" + analyticsDays),
    api("/system/health"),
  ]);
  const t = data.totals || {};
  const anomalies = data.anomalies || [];
  const teams = data.usage_by_team || [];
  const host = $("global-view");

  const pills = el("div", undefined, "window-pills");
  [7, 14, 30].forEach((d) => {
    const btn = button(d + "d", async () => {
      analyticsDays = d;
      await renderGlobalOverview();
    }, analyticsDays === d ? "active" : "");
    pills.append(btn);
  });

  const head = add(
    el("div", undefined, "view-header"),
    add(el("div"), el("p", "PLATFORM ANALYTICS", "eyebrow"), el("h1", "Lakehouse Overview"), el("p", "Live telemetry across PostgreSQL catalog, ZSTD Parquet storage, DuckDB query engine, and governance controls.")),
    pills
  );

  // Quick launcher strip
  const ingTable = (data.tables || []).find((x) => x.table_name === "Ingestions");
  const ordTable = (data.tables || []).find((x) => x.table_name === "Online Orders");
  const telTable = (data.tables || []).find((x) => x.table_name === "Small File Telemetry");
  const quick = el("div", undefined, "quick-strip");
  if (ingTable) { const b = add(el("button", undefined, "quick-chip"), el("i"), el("span", "Explore 20M-row Ingestions")); b.type = "button"; b.onclick = () => run(() => openTableById(ingTable.table_id, "analytics")); quick.append(b); }
  if (ordTable) { const b = add(el("button", undefined, "quick-chip"), el("i"), el("span", "Time-travel Online Orders (V1/V2)")); b.type = "button"; b.onclick = () => run(() => openTableById(ordTable.table_id, "history")); quick.append(b); }
  if (telTable) { const b = add(el("button", undefined, "quick-chip"), el("i"), el("span", "Compact 12 small files")); b.type = "button"; b.onclick = () => run(async () => { mode = "global"; globalView = "storage"; ds = null; tid = null; renderSidebarDatasets(); renderSidebarTables(); await renderActive(); }); quick.append(b); }
  { const b = add(el("button", undefined, "quick-chip"), el("i"), el("span", "Governance & Erasure Hub")); b.type = "button"; b.onclick = () => run(async () => { mode = "global"; globalView = "governance"; ds = null; tid = null; renderSidebarDatasets(); renderSidebarTables(); await renderActive(); }); quick.append(b); }

  const ratio = t.raw_postgres_demo_bytes && t.parquet_bytes ? (t.raw_postgres_demo_bytes / Math.max(t.parquet_bytes, 1)) : 0;
  const kpis = add(
    el("div", undefined, "metrics cols-5"),
    kpiTile("Committed rows", fmtCompact(t.committed_rows), { text: fmt(t.committed_rows) + " ATF-1 rows" }, "hero"),
    kpiTile("Parquet storage", fmtBytes(t.parquet_bytes), { text: ratio > 0 ? `${ratio.toFixed(1)}× smaller than PG` : fmt(t.parquet_files) + " ZSTD files" }),
    kpiTile("Queries (" + analyticsDays + "d)", fmt(t.queries), { text: "avg " + (t.avg_query_ms || 0) + " ms latency", cls: "good" }),
    kpiTile("Estimated cost", fmtUsd(t.estimated_cost_usd), { text: teams.length + " active teams" }),
    kpiTile("Quality & policies", (t.quality_passed || 0) + "/" + (t.quality_runs || 0) + " passed", { text: (t.policies || 0) + " policies · " + anomalies.length + " anomalies", cls: anomalies.length ? "warn" : "good" })
  );

  // Live System Health & Implemented Technology Stack
  const healthCard = card(
    "System health & implemented stack",
    "Live runtime probes against active Docker services and engines.",
    badge((health.status || "healthy").toUpperCase() + " · " + (health.components || []).length + " engines")
  );
  const hGrid = el("div", undefined, "health-grid");
  (health.components || []).forEach((comp) => {
    const kv = el("div", undefined, "health-kv");
    const m = comp.metrics || {};
    if (m.db_bytes !== undefined) kv.append(el("span", "DB: " + fmtBytes(m.db_bytes)));
    if (m.connections !== undefined) kv.append(el("span", "Conns: " + m.connections));
    if (m.objects !== undefined) kv.append(el("span", fmt(m.objects) + " objects"));
    if (m.bytes !== undefined) kv.append(el("span", fmtBytes(m.bytes)));
    if (m.memory_limit) kv.append(el("span", "Mem: " + m.memory_limit));
    if (m.max_scan_bytes) kv.append(el("span", "Scan cap: " + fmtBytes(m.max_scan_bytes)));
    if (m.codec) kv.append(el("span", "Codec: " + m.codec));
    if (m.max_file_rows) kv.append(el("span", fmtCompact(m.max_file_rows) + " rows/file"));
    if (m.committed_rows !== undefined) kv.append(el("span", fmtCompact(m.committed_rows) + " rows"));
    if (m.tables !== undefined) kv.append(el("span", m.tables + " tables"));
    if (m.policies !== undefined) kv.append(el("span", m.policies + " policies"));
    if (m.quality_rules !== undefined) kv.append(el("span", m.quality_rules + " rules"));
    if (m.lineage_edges !== undefined) kv.append(el("span", m.lineage_edges + " lineage"));
    hGrid.append(
      add(
        el("div", undefined, "health-card"),
        add(el("div", undefined, "health-top"), add(el("div", undefined, "health-name"), el("span", undefined, "pulse-dot"), el("span", comp.name)), badge(comp.latency_ms + " ms", "neutral")),
        el("div", comp.version, "health-ver"),
        el("div", comp.role, "health-role"),
        kv
      )
    );
  });
  healthCard.append(hGrid);
  if ((health.separate_services || []).length) {
    const nb = el("div", undefined, "notice-bar");
    health.separate_services.forEach((s) => {
      nb.append(add(el("span"), el("strong", s.name + ": "), el("span", s.note)));
    });
    healthCard.append(nb);
  }

  // Row 1: Daily Query Volume & Cost (2/3) + Transaction Outcomes Donut (1/3)
  const dailyPts = (data.usage_daily || []).map((d) => ({
    label: fmtDate(d.day),
    value: d.queries,
    tip: `${fmtDate(d.day)}: ${d.queries} queries · avg ${Number(d.avg_ms).toFixed(1)} ms · ${fmtUsd(d.estimated_cost)}`,
  }));
  const queryTrendCard = card(
    "Query volume trend",
    "DuckDB queries executed across all datasets over the last " + analyticsDays + " days.",
    badge(fmt(t.queries) + " total", "info")
  );
  queryTrendCard.append(svgAreaChart(dailyPts, { height: 220, valueFmt: (v) => Math.round(v).toString(), color: "#174b35" }));

  const tx = data.transactions || { committed: 0, conflicted: 0, aborted: 0, active: 0 };
  const txDonutCard = card("Transaction outcomes", "Optimistic concurrency commit history across tables.");
  txDonutCard.append(
    svgDonutChart(
      [
        { label: "Committed", value: tx.committed, color: "#174b35" },
        { label: "Conflicted", value: tx.conflicted, color: "#c28222" },
        { label: "Aborted", value: tx.aborted, color: "#a93832" },
        { label: "Open / staged", value: tx.active, color: "#3d6d8f" },
      ],
      { centerLabel: fmt(tx.committed + tx.conflicted + tx.aborted + tx.active), centerSub: "txns", valueFmt: fmt }
    )
  );
  const row1 = add(el("div", undefined, "dash-grid g-2-1"), queryTrendCard, txDonutCard);

  // Row 2: Team Cost Showback (1/2) + Daily Latency Trend (1/2)
  const teamCard = card(
    "Cost showback per team",
    "Attributed by verified bytes scanned and query wall time.",
    badge(fmtUsd(t.estimated_cost_usd), "warn")
  );
  teamCard.append(
    hBarList(
      teams.map((u, i) => ({
        label: u.team,
        value: Number(u.estimated_cost),
        display: `${fmtUsd(u.estimated_cost)} · ${u.queries} q`,
        color: PALETTE[i % PALETTE.length],
      }))
    )
  );

  const latencyPts = (data.usage_daily || []).map((d) => ({
    label: fmtDate(d.day),
    value: Number(d.avg_ms || 0),
    tip: `${fmtDate(d.day)}: avg ${Number(d.avg_ms).toFixed(1)} ms · ${fmtBytes(d.verified_bytes)} scanned`,
  }));
  const latencyCard = card("Average query latency", "End-to-end verified Parquet read + DuckDB execution (ms).", badge((t.avg_query_ms || 0) + " ms avg"));
  latencyCard.append(svgAreaChart(latencyPts, { height: 210, valueFmt: (v) => Math.round(v) + "ms", color: "#3d6d8f", fill: "rgba(61,109,143,0.12)" }));
  const row2 = add(el("div", undefined, "dash-grid g-1-1"), teamCard, latencyCard);

  // Row 3: Daily Data Scanned (1/2) + Most Queried Tables (1/2)
  const scanPts = (data.usage_daily || []).map((d) => ({
    label: fmtDate(d.day),
    value: Number(d.verified_bytes || 0),
    tip: `${fmtDate(d.day)}: ${fmtBytes(d.verified_bytes)} scanned · ${fmtUsd(d.estimated_cost)}`,
  }));
  const scanCard = card("Daily verified data scanned", "Checksum-verified Parquet bytes read by DuckDB each day.");
  scanCard.append(svgAreaChart(scanPts, { height: 210, valueFmt: fmtBytes, color: "#c28222", fill: "rgba(194,130,34,0.12)" }));

  const hotCard = card("Most queried tables", "Table hotness ranked by query volume over the selected window.");
  hotCard.append(
    hBarList(
      (data.usage_by_table || []).slice(0, 7).map((u, i) => ({
        label: u.table_name,
        value: Number(u.queries || 0),
        display: `${u.queries} q · avg ${Number(u.avg_ms || 0).toFixed(0)} ms`,
        color: PALETTE[i % PALETTE.length],
      })),
      { valueFmt: fmt }
    )
  );
  const row2b = add(el("div", undefined, "dash-grid g-1-1"), scanCard, hotCard);

  // Row 4: Row distribution by table (1/2) + Parquet File Size Histogram (1/2)
  const tblDistCard = card("Rows by table", "Committed ATF-1 row counts across the catalog.");
  tblDistCard.append(
    svgBarChart(
      (data.tables || []).map((r, i) => ({
        label: r.table_name,
        value: r.row_count,
        color: PALETTE[i % PALETTE.length],
        tip: `${r.dataset_name} / ${r.table_name}: ${fmt(r.row_count)} rows · ${fmtBytes(r.parquet_bytes)}`,
      })),
      { height: 220, valueFmt: fmtCompact }
    )
  );

  const fileHistCard = card("Parquet file size distribution", "All ZSTD-compressed object files stored in Atlas warehouse.");
  fileHistCard.append(
    svgBarChart(
      (data.file_size_distribution || []).map((b, i) => ({
        label: b.label,
        value: b.count,
        color: ["#c28222", "#3b8264", "#174b35", "#3d6d8f"][i % 4],
        tip: `${b.label}: ${fmt(b.count)} files`,
      })),
      { height: 220, valueFmt: fmt }
    )
  );
  const row3 = add(el("div", undefined, "dash-grid g-1-1"), tblDistCard, fileHistCard);

  // Row 5: Interactive Lineage DAG + Audit Feed
  const linCard = card(
    "Data lineage DAG",
    "Click any node to jump into the table explorer and downstream impact.",
    button("Open Governance Hub", async () => { mode = "global"; globalView = "governance"; govSubTab = "lineage"; ds = null; tid = null; renderSidebarDatasets(); renderSidebarTables(); await renderActive(); }, "ghost-btn")
  );
  linCard.append(svgLineageGraph(data.lineage || [], (id) => openTableById(id, "governance")));

  const auditCard = card("Recent access & commit audit", "Immutable event trail recorded across tables.");
  if ((data.recent_audit || []).length) {
    const list = el("div", undefined, "audit-list");
    data.recent_audit.slice(0, 8).forEach((ev) => {
      const dotCls = ev.action.includes("denied") || ev.action.includes("blocked") ? "bad" : ev.action.includes("erasure") ? "warn" : "";
      list.append(
        add(
          el("div", undefined, "audit-item"),
          add(el("div", undefined, "audit-left"), el("span", undefined, "audit-dot " + dotCls), el("strong", ev.action), el("small", ev.table_name)),
          el("small", fmtTime(ev.occurred_at))
        )
      );
    });
    auditCard.append(list);
  } else {
    auditCard.append(emptyState("No audit events yet", "Operations will appear here."));
  }
  const row4 = add(el("div", undefined, "dash-grid g-2-1"), linCard, auditCard);

  // Row 6: Quick summary table of datasets
  const tableCard = card(
    "Table health & scale matrix",
    ratio > 0 ? `ZSTD Parquet is ~${ratio.toFixed(1)}× smaller than the raw Postgres demo_scale_20m heap (${fmtBytes(t.raw_postgres_demo_bytes)}).` : "All active ATF-1 tables in the catalog.",
    button("Search catalog", async () => { mode = "global"; globalView = "catalog"; ds = null; tid = null; renderSidebarDatasets(); renderSidebarTables(); await renderActive(); }, "ghost-btn")
  );
  const maxRows = Math.max(...(data.tables || []).map((r) => r.row_count), 1);
  tableCard.append(
    dataTable(
      ["Dataset", "Table", "Rows", "Share", "Version", "Files / Size", "Quality", "Action"],
      (data.tables || []).map((r) => {
        const barFill = el("div", undefined, "hbar-fill");
        barFill.style.width = Math.max(2, (r.row_count / maxRows) * 100).toFixed(1) + "%";
        barFill.style.background = "#174b35";
        const qBadge = r.quality_outcome === "PASSED" ? badge("PASSED") : r.quality_outcome === "FAILED" ? badge("FAILED", "danger") : badge("Unchecked", "neutral");
        return [
          r.dataset_name,
          r.table_name,
          fmt(r.row_count),
          add(el("div", undefined, "inline-bar"), add(el("div", undefined, "hbar-track"), barFill)),
          "V" + r.revision,
          `${r.file_count} · ${fmtBytes(r.parquet_bytes)}`,
          r.erasure_blocked ? badge("ERASURE HOLD", "warn") : qBadge,
          button("Explore", () => openTableById(r.table_id, "browse"), "ghost-btn"),
        ];
      })
    )
  );

  setChildren(host, head, quick, kpis, healthCard, el("div", undefined, "detail"), row1, row2, row2b, row3, row4, tableCard);
}

// ===== Global View 2: Data Catalog =====

async function renderGlobalCatalog() {
  const host = $("global-view");
  const head = add(
    el("div", undefined, "view-header"),
    add(el("div"), el("p", "SEARCHABLE CATALOG", "eyebrow"), el("h1", "Data Catalog"), el("p", "Cross-dataset search across all ATF-1 tables, schemas, snapshots, quality states, and policies.")),
    editable() ? add(el("div", undefined, "heading-actions"), button("New dataset", openNewDatasetModal, "secondary-btn"), button("New table", openNewTableModal, "primary")) : null
  );

  const search = input("catalog-search", "search", "");
  search.placeholder = "Search dataset or table name…";
  const resultHost = el("div");
  const statsHost = el("div", undefined, "metrics");

  async function runSearch() {
    const q = search.value.trim();
    const res = await api("/catalog/search" + (q ? "?q=" + encodeURIComponent(q) : ""));
    const rows = res.results || [];
    const totalRows = rows.reduce((a, r) => a + Number(r.row_count || 0), 0);
    const totalBytes = rows.reduce((a, r) => a + Number(r.parquet_bytes || 0), 0);
    setChildren(
      statsHost,
      kpiTile("Matching tables", fmt(rows.length), "across catalog"),
      kpiTile("Total rows", fmtCompact(totalRows), fmt(totalRows) + " rows"),
      kpiTile("Parquet size", fmtBytes(totalBytes), "ZSTD compressed"),
      kpiTile("Governed tables", fmt(rows.filter((r) => r.policy_count > 0 || r.rule_count > 0).length), "with rules or policies")
    );
    if (!rows.length) {
      setChildren(resultHost, emptyState("No matching tables", "Try clearing your search filter or create a new table."));
      return;
    }
    setChildren(
      resultHost,
      dataTable(
        ["Dataset", "Table", "Rows", "Version", "Columns", "Files / Size", "Quality", "Policies", "Status", "Actions"],
        rows.map((r) => [
          r.dataset_name,
          r.table_name,
          fmt(r.row_count),
          "V" + r.revision,
          fmt(r.column_count),
          `${r.file_count} · ${fmtBytes(r.parquet_bytes)}`,
          r.quality_outcome === "PASSED" ? badge("PASSED") : r.quality_outcome === "FAILED" ? badge("FAILED", "danger") : badge("Pending", "neutral"),
          r.policy_count ? badge(r.policy_count + " rules", "info") : badge("Open", "neutral"),
          r.erasure_blocked ? badge("Erasure hold", "warn") : badge("Active"),
          add(
            el("div", undefined, "actions"),
            button("Open", () => openTableById(r.table_id, "browse"), "primary"),
            button("Analytics", () => openTableById(r.table_id, "analytics"), "ghost-btn")
          ),
        ])
      )
    );
  }

  let debounceTimer;
  search.oninput = () => {
    clearTimeout(debounceTimer);
    debounceTimer = setTimeout(() => run(runSearch), 180);
  };

  const searchCard = card(
    "Registry search",
    "Filter across every dataset and table in real time.",
    add(el("div", undefined, "actions"), button("Search", runSearch, "primary"))
  );
  searchCard.append(add(el("div", undefined, "toolbar"), add(el("div", undefined, "search-box"), search)), resultHost);

  setChildren(host, head, statsHost, searchCard);
  await runSearch();
}

// ===== Global View 3: Governance Hub =====

async function renderGlobalGovernance() {
  const host = $("global-view");
  const summary = await api("/governance/summary");
  const head = add(
    el("div", undefined, "view-header"),
    add(el("div"), el("p", "SECURITY & COMPLIANCE", "eyebrow"), el("h1", "Governance Hub"), el("p", "Data-quality rules, anomaly detection, column masking/policy-as-code, lineage DAG, erasure workflow, and cost showback."))
  );

  const subTabs = el("div", undefined, "sub-tabs");
  [
    ["quality", `Quality & Anomalies (${summary.quality_alerts.length + summary.anomalies.length})`],
    ["policies", `Policies & Access (${summary.policies.length})`],
    ["lineage", `Lineage Graph (${summary.lineage.length})`],
    ["erasure", `Erasure Requests (${summary.erasure_requests.length})`],
    ["cost", "Usage & Cost Showback"],
  ].forEach(([key, lbl]) => {
    const b = button(lbl, async () => {
      govSubTab = key;
      await renderGlobalGovernance();
    }, govSubTab === key ? "active" : "");
    subTabs.append(b);
  });

  const body = el("div");
  if (govSubTab === "quality") {
    const anomCard = card("Detected anomalies", "Statistical row-count drift (z-score / >50% jump) and failed quality rule alerts.");
    anomCard.append(
      summary.anomalies.length
        ? dataTable(
            ["Table", "Type", "Severity", "Detail", "Detected"],
            summary.anomalies.map((a) => [
              a.table_name,
              a.kind,
              badge(a.severity.toUpperCase(), a.severity === "high" ? "danger" : "warn"),
              a.kind === "row_count_drift" ? `V${a.revision}: ${a.delta_rows > 0 ? "+" : ""}${fmt(a.delta_rows)} (${a.pct_change}%, z=${a.z_score})` : `${a.rule_name}: metric=${a.metric} vs ${a.threshold}`,
              fmtTime(a.detected_at),
            ])
          )
        : emptyState("No active anomalies", "All quality checks and snapshot deltas look normal.")
    );
    const rulesCard = card("All data-quality rules", "Active and versioned rules pinned per table.");
    rulesCard.append(
      summary.quality_rules.length
        ? dataTable(
            ["Table", "Rule", "Kind", "Version", "Threshold", "Status", "Action"],
            summary.quality_rules.map((r) => [
              r.table_name,
              r.name,
              badge(r.kind, "info"),
              "v" + r.version,
              String(r.threshold),
              r.enabled ? badge("Enabled") : badge("Superseded", "neutral"),
              editable() && r.enabled
                ? button("Run now", async () => {
                    const runRes = await api("/quality/run", { table_id: r.table_id });
                    status(`Quality run ${runRes.outcome} on ${r.table_name}`);
                    await renderGlobalGovernance();
                  }, "ghost-btn")
                : "—",
            ])
          )
        : emptyState("No quality rules configured", "Create a rule from a table's Governance tab.")
    );
    setChildren(body, anomCard, rulesCard);
  } else if (govSubTab === "policies") {
    const secCallout = add(
      el("div", undefined, "callout info"),
      el("span", "Query-time enforcement: exact-principal deny, null, and redact policies block filter/sort/group side channels. Direct DB/storage access requires infrastructure IAM and TLS/KMS encryption at rest.")
    );
    const polCard = card(
      "Column-level access policies",
      "Active masking and deny rules enforced inside the DuckDB query engine.",
      editable() ? button("Apply policy-as-code", openPolicyBundleModal, "primary") : null
    );
    polCard.append(
      summary.policies.length
        ? dataTable(
            ["Table", "Column", "Field ID", "Principal", "Action", "Status"],
            summary.policies.map((p) => [
              p.table_name,
              p.column_name || "f_" + p.field_id,
              p.field_id,
              p.principal,
              badge(p.action.toUpperCase(), p.action === "deny" ? "danger" : "warn"),
              p.enabled ? badge("Active") : badge("Disabled", "neutral"),
            ])
          )
        : emptyState("No column policies configured", "Click Apply policy-as-code to add declarative masking rules.")
    );
    setChildren(body, secCallout, polCard);
  } else if (govSubTab === "lineage") {
    const linCard = card(
      "Interactive lineage graph",
      "Directed acyclic graph of snapshot-level table dependencies. Click any node to inspect.",
      editable() ? button("Add lineage edge", openAddLineageModal, "primary") : null
    );
    linCard.append(svgLineageGraph(summary.lineage, (id) => openTableById(id, "governance")));
    const edgeCard = card("Declared lineage edges", "Cycle-checked edges with stable field_id mappings used for impact analysis and erasure propagation.");
    edgeCard.append(
      summary.lineage.length
        ? dataTable(
            ["Source table", "Target table", "Mapped fields", "Created by", "Created", "Impact"],
            summary.lineage.map((e) => [
              e.source_table_name,
              e.target_table_name,
              (e.field_mapping || []).map((m) => `f_${m.source_field_id}→f_${m.target_field_id}`).join(", ") || "—",
              e.created_by,
              fmtTime(e.created_at),
              button("Analyze", async () => {
                const imp = await api("/lineage/" + e.source_table_id + "/impact");
                modal("Downstream impact: " + e.source_table_name, [
                  el("p", `Affects ${imp.nodes.length} downstream table(s).`, "detail"),
                  imp.nodes.length ? dataTable(["Table", "Depth"], imp.nodes.map((n) => [n.name, n.depth])) : el("p", "No downstream tables."),
                ], async () => {}, "Close");
              }, "ghost-btn"),
            ])
          )
        : emptyState("No lineage edges yet", "Add an edge to track upstream/downstream dependencies.")
    );
    setChildren(body, linCard, edgeCard);
  } else if (govSubTab === "erasure") {
    const note = add(
      el("div", undefined, "callout"),
      el("span", "Erasure requests immediately block reads across the root table and lineage descendants. Running Execute & Verify rewrites active snapshots to remove matching SHA-256 subject fingerprints and verifies 0 remaining matches (historical immutable snapshot files are retained and explicitly disclosed).")
    );
    const erCard = card(
      "Privacy erasure requests",
      "SHA-256 subject fingerprints only — raw PII is never stored in erasure records.",
      editable() ? button("New erasure request", openErasureModal, "primary") : null
    );
    erCard.append(
      summary.erasure_requests.length
        ? dataTable(
            ["Root table", "Field ID", "Fingerprint", "Affected", "State", "Purge status", "Action"],
            summary.erasure_requests.map((r) => [
              r.root_table_name,
              "f_" + r.field_id,
              r.subject_fingerprint.slice(0, 14) + "…",
              (r.affected_table_ids || []).length + " table(s)",
              badge(r.state, r.state === "VERIFIED" ? "" : "warn"),
              r.physical_purge,
              r.state !== "VERIFIED" && editable()
                ? button("Execute & Verify", async () => {
                    const out = await api("/erasure/" + r.id + "/execute", {});
                    status(`Erasure ${out.state}: active snapshots verified`);
                    await renderGlobalGovernance();
                  }, "primary")
                : button("Evidence", () => {
                    modal("Erasure verification evidence", [el("pre", JSON.stringify(r.verification || {}, null, 2), "mono-box")], async () => {}, "Close");
                  }, "ghost-btn"),
            ])
          )
        : emptyState("No erasure requests", "Submit an erasure request with a SHA-256 subject fingerprint to test propagation.")
    );
    setChildren(body, note, erCard);
  } else if (govSubTab === "cost") {
    const usage = summary.usage || [];
    const totalCost = usage.reduce((a, u) => a + Number(u.estimated_cost || 0), 0);
    const totalBytes = usage.reduce((a, u) => a + Number(u.verified_bytes || 0), 0);
    const totalQ = usage.reduce((a, u) => a + Number(u.queries || 0), 0);
    const strip = add(
      el("div", undefined, "metrics"),
      kpiTile("31d total cost", fmtUsd(totalCost), "configured estimate"),
      kpiTile("Total queries", fmt(totalQ), "across teams"),
      kpiTile("Verified bytes read", fmtBytes(totalBytes), "checksum verified"),
      kpiTile("Teams tracked", fmt(usage.length), "active consumers")
    );
    const chartCard = card("Team cost attribution", "Local cost showback based on verified Parquet bytes + DuckDB wall time.");
    chartCard.append(
      svgBarChart(
        usage.map((u, i) => ({
          label: u.team,
          value: Number(u.estimated_cost),
          color: PALETTE[i % PALETTE.length],
          tip: `${u.team}: ${fmtUsd(u.estimated_cost)} · ${u.queries} queries · ${fmtBytes(u.verified_bytes)}`,
        })),
        { height: 220, valueFmt: fmtUsd }
      )
    );
    const tblCard = card("Detailed team showback", "31-day rolling breakdown per team.");
    tblCard.append(
      dataTable(
        ["Team", "Queries", "Verified bytes", "Total wall time", "Result rows", "Estimated cost"],
        usage.map((u) => [u.team, fmt(u.queries), fmtBytes(u.verified_bytes), (Number(u.elapsed_ms) / 1000).toFixed(2) + " s", fmt(u.result_rows), fmtUsd(u.estimated_cost)])
      )
    );
    setChildren(body, strip, chartCard, tblCard);
  }

  setChildren(host, head, subTabs, body);
}

// ===== Global View 4: Scale & Storage =====

async function renderGlobalStorage() {
  const host = $("global-view");
  const data = await api("/analytics/overview?days=30");
  const t = data.totals;
  const ratio = t.raw_postgres_demo_bytes && t.parquet_bytes ? (t.raw_postgres_demo_bytes / Math.max(t.parquet_bytes, 1)).toFixed(1) : "—";

  const head = add(
    el("div", undefined, "view-header"),
    add(el("div"), el("p", "STORAGE & COMPACTION", "eyebrow"), el("h1", "Scale & Storage"), el("p", "Inspect ZSTD Parquet file efficiency, compression ratio vs raw PostgreSQL, and compact fragmented tables with live before/after measurements."))
  );

  const kpis = add(
    el("div", undefined, "metrics"),
    kpiTile("ATF-1 committed rows", fmt(t.committed_rows), fmt(t.parquet_files) + " active files", "hero"),
    kpiTile("Active Parquet size", fmtBytes(t.parquet_bytes), "avg " + fmtBytes(t.parquet_bytes / Math.max(t.parquet_files, 1)) + " / file"),
    kpiTile("Compression vs PG", ratio + "× smaller", `PG demo heap: ${fmtBytes(t.raw_postgres_demo_bytes)}`),
    kpiTile("Compaction candidates", fmt((data.compaction_candidates || []).length), "tables with >1 file")
  );

  const histCard = card("File size histogram", "Distribution of all stored ZSTD Parquet files in atlas-warehouse.");
  histCard.append(
    svgBarChart(
      (data.file_size_distribution || []).map((b, i) => ({
        label: b.label, value: b.count, color: ["#c28222", "#3b8264", "#174b35", "#3d6d8f"][i % 4],
      })),
      { height: 220, valueFmt: fmt }
    )
  );

  const sizeVsPg = card("Columnar efficiency", "Comparing committed ATF-1 ZSTD Parquet storage against raw PostgreSQL heap.");
  sizeVsPg.append(
    hBarList([
      { label: "ATF-1 ZSTD Parquet (active)", value: t.parquet_bytes, display: fmtBytes(t.parquet_bytes), color: "#174b35" },
      { label: "All warehouse files (incl. history)", value: t.stored_bytes_all, display: fmtBytes(t.stored_bytes_all), color: "#3b8264" },
      { label: "Raw Postgres demo_scale_20m heap", value: t.raw_postgres_demo_bytes, display: fmtBytes(t.raw_postgres_demo_bytes), color: "#c28222" },
    ], { valueFmt: fmtBytes })
  );

  const row1 = add(el("div", undefined, "dash-grid g-1-1"), histCard, sizeVsPg);

  const compResultHost = el("div");
  const candCard = card("Small-file compaction candidates", "Compact fragmented tables and measure exact before/after file count and byte savings.");
  candCard.append(
    (data.compaction_candidates || []).length
      ? dataTable(
          ["Table", "Rows", "Active files", "Active bytes", "Avg file size", "Action"],
          data.compaction_candidates.map((c) => [
            c.name,
            fmt(c.rows),
            fmt(c.files),
            fmtBytes(c.bytes),
            fmtBytes(c.bytes / Math.max(c.files, 1)),
            editable()
              ? button("Compact & measure", async () => {
                  const detail = await api("/tables/" + c.id);
                  const res = await api("/tables/" + c.id + "/compact", { key: nonce(), expected_revision: detail.table.revision });
                  setChildren(
                    compResultHost,
                    add(
                      el("div", undefined, "callout ok"),
                      el("span", `Measured compaction on ${c.name}: ${res.before_files} → ${res.after_files} files (${res.file_reduction_pct}% fewer), ${fmtBytes(res.before_bytes)} → ${fmtBytes(res.after_bytes)} (${res.byte_reduction_pct}% savings) in ${res.elapsed_ms} ms.`)
                    )
                  );
                  await loadCatalogSidebar();
                  await renderGlobalStorage();
                }, "primary")
              : badge("Read-only", "neutral"),
          ])
        )
      : emptyState("All tables compacted", "No tables currently have more than one active Parquet file."),
    compResultHost
  );

  setChildren(host, head, kpis, row1, candCard);
}

// ===== Global View 5: DuckDB Lab & System Health =====

async function renderGlobalLab() {
  const host = $("global-view");
  const health = await api("/system/health");
  const rt = health.runtime || {};

  const head = add(
    el("div", undefined, "view-header"),
    add(el("div"), el("p", "QUERY ENGINE & DIAGNOSTICS", "eyebrow"), el("h1", "DuckDB Lab & Health"), el("p", "Run live DuckDB benchmarks, time-travel diffs, optimistic concurrency checks, and inspect real container/engine health.")),
    button("Re-run health probe", () => renderGlobalLab(), "secondary-btn")
  );

  // Runtime KPI strip
  const rtKpis = add(
    el("div", undefined, "metrics cols-5"),
    kpiTile("Engine status", (health.status || "healthy").toUpperCase(), (health.components || []).length + " live probes OK", "hero"),
    kpiTile("DuckDB version", ((health.components || []).find((x) => x.id === "duckdb")?.version || "DuckDB").replace("DuckDB ", ""), "1 thread · 128 MB cap"),
    kpiTile("Container RSS", (rt.rss_mb || 0) + " MiB", `${rt.cpus || 1} CPU · PID ${rt.pid || "—"}`),
    kpiTile("Disk free", (rt.disk_free_gb || 0) + " GiB", `${rt.disk_used_pct || 0}% of ${rt.disk_total_gb || 0} GiB used`, rt.disk_used_pct > 90 ? "warn" : "good"),
    kpiTile("PG cache hit", ((health.components || []).find((x) => x.id === "postgres")?.metrics?.cache_hit_pct ?? 100) + "%", "catalog buffer hit ratio", "good")
  );

  // Interactive Lab Controls
  const tblSel = select("lab-table", allTables.map((t) => ({ label: `${t.dataset_name} / ${t.table_name} (${fmtCompact(t.row_count)})`, value: t.table_id })));
  const ing = allTables.find((t) => t.table_name === "Ingestions");
  if (ing) tblSel.value = ing.table_id;
  const outputHost = el("div");

  const benchBtn = button("Run DuckDB benchmark", async () => {
    setChildren(outputHost, el("div", "Running checksum-verified DuckDB scan…", "loading-pulse"));
    const res = await api("/lab/benchmark", { table_id: tblSel.value });
    setChildren(
      outputHost,
      add(
        el("div", undefined, "metrics"),
        kpiTile("Throughput", fmt(res.rows_per_sec) + " rows/s", `${fmt(res.row_count)} rows scanned`, "hero"),
        kpiTile("Bandwidth", res.mb_per_sec + " MiB/s", `${res.verified_files} Parquet files verified`),
        kpiTile("DuckDB engine", res.engine_ms + " ms", `wall: ${res.wall_ms} ms`),
        kpiTile("Bytes verified", fmtBytes(res.verified_bytes), `snapshot V${res.revision}`)
      ),
      dataTable(res.columns, res.rows)
    );
    status(`Benchmarked ${res.table_name}: ${fmt(res.rows_per_sec)} rows/s`);
  }, "primary");

  const ttBtn = button("Run time-travel diff", async () => {
    setChildren(outputHost, el("div", "Querying historical vs latest snapshot via DuckDB…", "loading-pulse"));
    const res = await api("/lab/time-travel-diff?table_id=" + tblSel.value);
    setChildren(
      outputHost,
      add(
        el("div", undefined, "callout info"),
        el("span", `${res.table_name}: V${res.from_revision} (${fmt(res.from_rows)} rows, ${res.from_ms} ms) → V${res.to_revision} (${fmt(res.to_rows)} rows, ${res.to_ms} ms) · delta: ${res.delta_rows >= 0 ? "+" : ""}${fmt(res.delta_rows)} rows.`)
      )
    );
    status(`Time-travel diff complete on ${res.table_name}`);
  }, "secondary-btn");

  const conflictBtn = button("Test writer conflict", async () => {
    setChildren(outputHost, el("div", "Testing optimistic concurrency revision guard…", "loading-pulse"));
    const res = await api("/lab/conflict-demo", { table_id: tblSel.value });
    setChildren(
      outputHost,
      add(
        el("div", undefined, "callout ok"),
        el("span", `${res.table_name} (current V${res.current_revision}): stale write targeting V${res.attempted_stale_revision} was ${res.stale_rejected ? "REJECTED (Conflict)" : "NOT rejected"} · current-revision write accepted and aborted cleanly.`)
      )
    );
    status(`Conflict guard verified on ${res.table_name}`);
  }, "secondary-btn");

  const labCard = card(
    "Interactive engine labs",
    "Execute real verified benchmarks, snapshot diffs, and optimistic-locking conflict checks against live Docker storage."
  );
  labCard.append(
    add(el("div", undefined, "toolbar"), label("Target table", tblSel), benchBtn, ttBtn, conflictBtn),
    outputHost
  );

  // Full System Health Component Grid
  const healthCard = card(
    "Live component health probes",
    "Checked at " + fmtTime(health.checked_at) + " inside the running web container.",
    badge("ALL HEALTHY")
  );
  const hGrid = el("div", undefined, "health-grid");
  (health.components || []).forEach((comp) => {
    const kv = el("div", undefined, "health-kv");
    Object.entries(comp.metrics || {}).forEach(([k, v]) => {
      kv.append(el("span", `${k}: ${k.includes("bytes") ? fmtBytes(v) : v}`));
    });
    hGrid.append(
      add(
        el("div", undefined, "health-card"),
        add(el("div", undefined, "health-top"), add(el("div", undefined, "health-name"), el("span", undefined, "pulse-dot"), el("span", comp.name)), badge(comp.latency_ms + " ms", "neutral")),
        el("div", comp.version, "health-ver"),
        el("div", comp.role, "health-role"),
        kv
      )
    );
  });
  healthCard.append(hGrid);
  if ((health.separate_services || []).length) {
    const nb = el("div", undefined, "notice-bar");
    health.separate_services.forEach((s) => {
      nb.append(add(el("span"), el("strong", s.name + ": "), el("span", s.note)));
    });
    healthCard.append(nb);
  }

  setChildren(host, head, rtKpis, labCard, healthCard);
}

// ===== Table View =====

async function refreshTable() {
  if (!tid) return;
  info = await api("/tables/" + tid);
  const dsName = dsList.find((d) => d.id === info.table.dataset_id)?.name || ds?.name || "Workspace";
  $("crumb").textContent = `${dsName} / ${info.table.name}`;
  $("table-eyebrow").textContent = dsName.toUpperCase() + " · ATF-1 TABLE";
  $("table-name").textContent = info.table.name;
  $("subtitle").textContent = `Verified snapshot ${info.snapshot.id.slice(0, 8)}… · ${info.snapshot.operation} · ${fmtTime(info.snapshot.committed_at)}`;
  $("row-count").textContent = fmt(info.snapshot.row_count);
  $("version").textContent = "V" + info.table.revision;
  $("files").textContent = fmt(info.files);
  $("column-count").textContent = fmt(info.columns.length);
  await renderTableTab();
}

function query(spec) {
  return api("/query", { table_id: tid, spec, ...(selectedRevision === null ? {} : { revision: selectedRevision }) });
}
function valueFor(c, v) {
  if (["int64", "double"].includes(c.logical_type)) {
    if (v.trim() === "") throw Error("Enter a number");
    return Number(v);
  }
  if (c.logical_type === "boolean") {
    if (!["true", "false"].includes(v)) throw Error("Use true or false");
    return v === "true";
  }
  return v;
}

async function renderTableTab() {
  for (const b of $("tabs").querySelectorAll("button")) b.classList.toggle("active", b.dataset.tab === tab);
  const panel = $("panel");
  setChildren(panel, el("div", "Loading…", "loading-pulse"));
  const handlers = {
    browse: tableBrowse,
    analytics: tableAnalytics,
    history: tableHistory,
    schema: tableSchema,
    transactions: tableTransactions,
    maintenance: tableMaintenance,
    governance: tableGovernance,
  };
  try {
    const fn = handlers[tab] || tableBrowse;
    const node = await fn();
    setChildren(panel, node);
  } catch (e) {
    setChildren(panel, add(el("div", undefined, "callout"), el("span", e.message)));
    status(e.message, true);
  }
}

async function tableBrowse() {
  const c = card("Explore records", "Browse a verified snapshot. Apply filters, sort, or time-travel by revision.");
  let columns = info.columns;
  if (selectedRevision !== null && selectedRevision !== info.table.revision) {
    const hist = await api("/tables/" + tid + "/snapshots");
    const s = hist.find((x) => x.revision === selectedRevision);
    if (s) columns = await api("/tables/" + tid + "/columns?schema=" + s.schema_id);
  }
  const names = columns.map((col) => col.name);
  const filter = select("filter-column", [{ label: "No filter", value: "" }, ...names]);
  const op = select("filter-op", ["eq", "ne", "gt", "gte", "lt", "lte", "is_null", "not_null"]);
  const val = input("filter-value");
  const sort = select("sort-column", names);
  const direction = select("sort-direction", ["asc", "desc"]);
  if (viewSpec) {
    filter.value = viewSpec.filter;
    op.value = viewSpec.op;
    val.value = viewSpec.val;
    sort.value = viewSpec.sort;
    direction.value = viewSpec.direction;
  }
  c.append(
    add(
      el("div", undefined, "toolbar"),
      label("Filter", filter),
      label("Condition", op),
      label("Value", val),
      label("Sort", sort),
      label("Direction", direction),
      button("Apply", async () => {
        viewSpec = { filter: filter.value, op: op.value, val: val.value, sort: sort.value, direction: direction.value };
        offset = 0;
        await renderTableTab();
      }, "primary")
    )
  );
  const filters = [];
  if (filter.value) {
    const f = { column: filter.value, op: op.value };
    if (!["is_null", "not_null"].includes(op.value)) f.value = valueFor(columns.find((x) => x.name === filter.value), val.value);
    filters.push(f);
  }
  const r = await query({ select: names, filters, sort: [{ column: sort.value, direction: direction.value }], limit: 25, offset });
  c.append(
    el("p", `Revision V${r.revision} · ${fmt(r.snapshot_rows)} committed rows · ${r.elapsed_ms} ms · ${fmtBytes(r.verified_bytes)} verified · est. ${fmtUsd(r.estimated_cost_usd)}`, "detail"),
    r.rows.length ? dataTable(r.columns, r.rows) : emptyState("No rows matched", "Adjust your filter or upload data.")
  );
  const controls = el("div", undefined, "toolbar");
  const prev = button("Previous", async () => { offset = Math.max(0, offset - 25); await renderTableTab(); });
  const next = button("Next", async () => { offset += 25; await renderTableTab(); });
  prev.disabled = offset === 0;
  next.disabled = !r.has_more;
  controls.append(prev, el("span", `${fmt(offset + (r.rows.length ? 1 : 0))}–${fmt(offset + r.rows.length)}`, "muted"), next);
  if (selectedRevision !== null) {
    controls.append(button("Return to latest", async () => { selectedRevision = null; offset = 0; viewSpec = null; await renderTableTab(); }, "ghost-btn"));
  }
  c.append(controls);
  return c;
}

async function tableAnalytics() {
  const wrap = el("div");
  const textCols = info.columns.filter((c) => ["utf8", "boolean", "date"].includes(c.logical_type));
  const numCols = info.columns.filter((c) => ["int64", "double"].includes(c.logical_type));
  const dim = select("ta-dim", [{ label: "All records", value: "" }, ...info.columns.map((c) => ({ label: c.name, value: c.name }))]);
  if (textCols.length) dim.value = textCols[0].name;
  const metric = select("ta-metric", [{ label: "Record count only", value: "" }, ...numCols.map((c) => ({ label: c.name, value: c.name }))]);
  if (numCols.length) metric.value = numCols[numCols.length - 1].name;

  const kpiHost = el("div", undefined, "metrics");
  const chartsHost = el("div", undefined, "dash-grid g-2-1");
  const detailHost = el("div");

  async function runAnalysis() {
    const spec = { aggregates: [{ op: "count", alias: "Records" }], limit: 50 };
    if (metric.value) {
      spec.aggregates.push(
        { op: "sum", column: metric.value, alias: "Sum" },
        { op: "avg", column: metric.value, alias: "Avg" },
        { op: "max", column: metric.value, alias: "Max" }
      );
    }
    if (dim.value) {
      spec.group_by = [dim.value];
      spec.sort = [{ column: "Records", direction: "desc" }];
    }
    const r = await query(spec);
    const rows = r.rows || [];
    const totalCount = rows.reduce((a, row) => a + Number(row[dim.value ? 1 : 0] || 0), 0);
    setChildren(
      kpiHost,
      kpiTile("Committed rows", fmtCompact(r.snapshot_rows), fmt(r.snapshot_rows) + " rows", "hero"),
      kpiTile("Groups returned", fmt(rows.length), dim.value ? "grouped by " + dim.value : "unfiltered total"),
      kpiTile("Query latency", r.elapsed_ms + " ms", fmtBytes(r.verified_bytes) + " scanned"),
      kpiTile("Query cost", fmtUsd(r.estimated_cost_usd), r.verified_files + " files verified")
    );

    const chartItems = rows.slice(0, 12).map((row, i) => ({
      label: dim.value ? String(row[0] ?? "NULL") : "Total",
      value: Number(row[dim.value ? 1 : 0] || 0),
      color: PALETTE[i % PALETTE.length],
    }));

    const barCard = card("Breakdown by " + (dim.value || "table"), "Top groups ranked by record count.");
    barCard.append(svgBarChart(chartItems, { height: 240, valueFmt: fmtCompact }));

    const donutCard = card("Share distribution", "Proportional share of top categories.");
    donutCard.append(svgDonutChart(chartItems.slice(0, 6), { centerLabel: fmtCompact(totalCount), centerSub: "records" }));

    setChildren(chartsHost, barCard, donutCard);
    const aggCard = card("Aggregated data", `Revision V${r.revision} · verified DuckDB execution.`, badge(r.elapsed_ms + " ms"));
    aggCard.append(dataTable(r.columns, rows));
    setChildren(detailHost, aggCard);
  }

  const controlsCard = card(
    "Table analytics",
    "Run live DuckDB aggregations directly on the verified Parquet snapshot.",
    button("Run analysis", runAnalysis, "primary")
  );
  controlsCard.append(add(el("div", undefined, "toolbar"), label("Group by dimension", dim), label("Numeric metric", metric)));

  setChildren(wrap, controlsCard, kpiHost, chartsHost, el("div", undefined, "detail"), detailHost);
  await runAnalysis();
  return wrap;
}

async function tableHistory() {
  const c = card("Version history & time travel", "Every committed snapshot is retained. Explore historical states or restore as a new revision.");
  const rows = await api("/tables/" + tid + "/snapshots");
  const pts = rows
    .slice()
    .reverse()
    .map((s) => ({ label: "V" + s.revision, value: s.row_count, tip: `V${s.revision} (${s.operation}): ${fmt(s.row_count)} rows` }));
  if (pts.length > 1) c.append(svgAreaChart(pts, { height: 180, valueFmt: fmtCompact }));
  c.append(
    el("div", undefined, "detail"),
    dataTable(
      ["Version", "Operation", "Rows", "Committed", "Actions"],
      rows.map((s) => {
        const actions = add(
          el("div", undefined, "actions"),
          button("Explore V" + s.revision, async () => { selectedRevision = s.revision; tab = "browse"; offset = 0; viewSpec = null; await renderTableTab(); }, "ghost-btn")
        );
        if (editable()) {
          actions.append(
            button("Restore V" + s.revision, () => modal("Restore version V" + s.revision, [el("p", `Creates a new version referencing ${fmt(s.row_count)} historical records. History is never overwritten.`)], async () => {
              await api("/tables/" + tid + "/restore", { snapshot_id: s.id, key: nonce(), expected_revision: info.table.revision });
              selectedRevision = null;
              await loadCatalogSidebar();
              await refreshTable();
              status("Version restored");
            }, "Restore"))
          );
        }
        return ["V" + s.revision, badge(s.operation, "info"), fmt(s.row_count), fmtTime(s.committed_at), actions];
      })
    )
  );
  return c;
}

async function tableSchema() {
  const c = card("Schema & columns", "Stable physical field identifiers preserve historical Parquet compatibility across evolution.");
  c.append(dataTable(["Field ID", "Physical", "Name", "Type", "Nullable"], info.columns.map((col) => [col.field_id, col.physical_name, col.name, badge(col.logical_type, "info"), col.nullable ? "Yes" : "No"])));
  if (editable()) {
    const action = select("schema-op", ["add", "rename", "drop", "widen"]);
    const name = input("schema-name");
    const target = input("schema-target");
    const type = select("schema-type", TYPES);
    c.append(
      add(
        el("div", undefined, "toolbar"),
        button("Evolve schema", () => modal("Change table schema", [
          label("Operation", action),
          label("Column name", name),
          label("New name (rename only)", target),
          label("Data type (add or widen)", type),
          el("p", "New columns are nullable. Drops hide the column from future schemas without destroying history.", "detail"),
        ], async () => {
          const change = { op: action.value, name: name.value };
          if (action.value === "rename") change.new_name = target.value;
          if (["add", "widen"].includes(action.value)) change.type = type.value;
          await api("/tables/" + tid + "/schema", { changes: [change], key: nonce(), expected_revision: info.table.revision });
          await loadCatalogSidebar();
          await refreshTable();
          status("Schema evolved");
        }, "Apply change"), "primary")
      )
    );
  }
  return c;
}

async function tableTransactions() {
  const c = card("Transactions", "Staged uploads stay invisible until prepared and committed with optimistic revision checks.");
  const rows = await api("/tables/" + tid + "/transactions");
  c.append(
    rows.length
      ? dataTable(
          ["Operation", "State", "Base rev", "Expires", "Actions"],
          rows.map((x) => {
            const a = el("div", undefined, "actions");
            if (editable()) {
              const ops = x.state === "STAGED" ? ["prepare", "commit", "abort", "recover", "expire"] : x.state === "OPEN" ? ["abort", "recover", "expire"] : ["recover"];
              for (const op of ops) {
                a.append(
                  button(op[0].toUpperCase() + op.slice(1), async () => {
                    await api(`/transactions/${x.id}/${op}`, {});
                    await loadCatalogSidebar();
                    await refreshTable();
                    status(`Transaction ${op} completed`);
                  }, "ghost-btn")
                );
              }
            }
            const bCls = x.state === "COMMITTED" ? "" : x.state === "CONFLICTED" || x.state === "ABORTED" ? "danger" : "warn";
            return [x.operation, badge(x.state, bCls), "V" + x.base_revision, fmtTime(x.expires_at), a];
          })
        )
      : emptyState("No transactions recorded", "Upload or evolve this table to create a transaction.")
  );
  return c;
}

async function tableMaintenance() {
  const wrap = el("div");
  const resultHost = el("div");
  const mCard = card("Maintenance & compaction", "Compact fragmented files with exact before/after metrics, reconcile orphan objects, and inspect audit history.");
  if (editable()) {
    mCard.append(
      add(
        el("div", undefined, "toolbar"),
        button("Compact files", () => modal("Compact table files", [
          el("p", "Compaction verifies exact ordered row equality and retains all historical files. Requires at least 2 active files."),
        ], async () => {
          const res = await api("/tables/" + tid + "/compact", { key: nonce(), expected_revision: info.table.revision });
          setChildren(
            resultHost,
            add(el("div", undefined, "callout ok"), el("span", `Compacted ${res.before_files} → ${res.after_files} files (${res.file_reduction_pct}% fewer), ${fmtBytes(res.before_bytes)} → ${fmtBytes(res.after_bytes)} (${res.byte_reduction_pct}% saved) in ${res.elapsed_ms} ms.`))
          );
          await loadCatalogSidebar();
          await refreshTable();
          status("Compaction committed");
        }, "Compact"), "primary"),
        button("Reconcile objects (dry run)", async () => {
          const r = await api("/tables/" + tid + "/reconcile", {});
          setChildren(resultHost, add(el("div", undefined, "callout info"), el("span", `Registered: ${r.registered} · Unregistered: ${r.unregistered} · Deleted: ${r.deleted.length}`)));
          status("Read-only reconciliation completed");
        }, "secondary-btn")
      ),
      resultHost
    );
  }
  const audit = await api("/tables/" + tid + "/audit");
  const auditCard = card("Table audit trail", "Immutable log of commits, queries, policy denials, and governance events.");
  auditCard.append(
    audit.length
      ? dataTable(["Action", "Timestamp"], audit.slice().reverse().map((x) => [x.action, fmtTime(x.occurred_at)]))
      : emptyState("No audit events", "Table operations are recorded automatically.")
  );
  setChildren(wrap, mCard, auditCard);
  return wrap;
}

async function tableGovernance() {
  const wrap = el("div");
  const [rules, runs, alerts, pols, impact] = await Promise.all([
    api("/quality/rules?table_id=" + tid),
    api("/quality/runs?table_id=" + tid),
    api("/quality/alerts?table_id=" + tid),
    api("/policies?table_id=" + tid),
    api("/lineage/" + tid + "/impact"),
  ]);

  const qCard = card(
    "Data quality",
    `${rules.length} rule(s) · ${runs.length} run(s) · ${alerts.length} alert(s)`,
    editable()
      ? add(
          el("div", undefined, "actions"),
          button("Add rule", openAddRuleModal, "ghost-btn"),
          button("Run checks", async () => {
            const res = await api("/quality/run", { table_id: tid });
            status(`Quality run ${res.outcome}`);
            await renderTableTab();
          }, "primary")
        )
      : null
  );
  qCard.append(
    rules.length
      ? dataTable(["Rule", "Kind", "Field ID", "Threshold", "Status"], rules.map((r) => [r.name, badge(r.kind, "info"), r.field_id ?? "—", String(r.threshold), r.enabled ? badge("Enabled") : badge("Old", "neutral")]))
      : emptyState("No quality rules", "Add a not_null, unique, min/max, or drift rule."),
    runs.length
      ? add(el("div", undefined, "detail"), dataTable(["Time", "Outcome", "Snapshot"], runs.slice(0, 6).map((r) => [fmtTime(r.created_at), badge(r.outcome, r.outcome === "PASSED" ? "" : "danger"), r.snapshot_id.slice(0, 8) + "…"])))
      : null
  );

  const pCard = card(
    "Column access policies",
    "Exact-principal deny, null, and redact policies enforced at query time.",
    editable() ? button("Add policy", openAddPolicyModal, "primary") : null
  );
  pCard.append(
    pols.length
      ? dataTable(["Field ID", "Principal", "Action", "Status"], pols.map((p) => ["f_" + p.field_id, p.principal, badge(p.action.toUpperCase(), p.action === "deny" ? "danger" : "warn"), p.enabled ? badge("Active") : badge("Off", "neutral")]))
      : emptyState("No policies on this table", "All authorized principals can read columns.")
  );

  const lCard = card("Downstream lineage impact", "Tables impacted if this table changes or receives an erasure request.");
  lCard.append(
    impact.edges && impact.edges.length
      ? svgLineageGraph(impact.edges.map((e) => ({
          ...e,
          source_table_name: allTables.find((t) => t.table_id === e.source_table_id)?.table_name || e.source_table_id.slice(0, 8),
          target_table_name: allTables.find((t) => t.table_id === e.target_table_id)?.table_name || e.target_table_id.slice(0, 8),
        })), (id) => openTableById(id, "governance"))
      : emptyState("No downstream dependents", "Declare lineage from the Governance Hub.")
  );

  setChildren(wrap, qCard, pCard, lCard);
  return wrap;
}

// ===== Modals & Actions =====

function openNewDatasetModal() {
  modal("Create a dataset", [label("Dataset name", input("dataset-name"))], async () => {
    ds = await api("/datasets", { name: $("dataset-name").value.trim() });
    await loadCatalogSidebar();
    status("Dataset created");
  });
}

function openNewTableModal() {
  if (!ds) return status("Create or select a dataset first", true);
  const list = el("div");
  function field() {
    const r = el("div", undefined, "form-row");
    const n = input("", "text", "");
    n.placeholder = "Column name";
    const t = select("", TYPES);
    const req = el("input");
    req.type = "checkbox";
    req.className = "required-field";
    r.append(label("Name", n), label("Type", t), label("Req", req), button("×", () => { if (list.children.length > 1) r.remove(); }, "ghost-btn"));
    list.append(r);
  }
  field();
  modal("Create table in " + ds.name, [label("Table name", input("create-table-name")), list, button("+ Add column", field, "ghost-btn")], async () => {
    const columns = [...list.children].map((r) => ({
      name: r.querySelector("input[type=text]").value.trim(),
      type: r.querySelector("select").value,
      nullable: !r.querySelector(".required-field").checked,
    }));
    const t = await api("/tables", { dataset_id: ds.id, name: $("create-table-name").value.trim(), columns });
    await loadCatalogSidebar();
    await openTableById(t.id, "browse");
    status("Table created");
  });
}

$("new-dataset").onclick = openNewDatasetModal;
$("new-table").onclick = openNewTableModal;

$("upload").onclick = () => {
  if (!info) return;
  const format = select("upload-format", ["csv", "json"]);
  const data = el("textarea");
  data.id = "upload-data";
  data.placeholder = info.columns.map((c) => c.name).join(",");
  const file = input("upload-file", "file");
  file.accept = ".csv,.json";
  file.onchange = async () => {
    if (file.files[0]) {
      if (file.files[0].size > 1900000) { $("modal-error").textContent = "File exceeds 1.9 MB inline upload cap"; return; }
      data.value = await file.files[0].text();
      format.value = file.files[0].name.endsWith(".json") ? "json" : "csv";
    }
  };
  const k = nonce(), base = info.table.revision;
  modal("Upload records", [el("p", "Up to 5,000 rows inline. Data is staged first and committed from Transactions.", "detail"), label("Format", format), label("Choose file", file), label("Payload", data)], async () => {
    const f = format.value;
    await api("/tables/" + tid + "/upload", { format: f, data: f === "json" ? JSON.parse(data.value) : data.value, key: k, expected_revision: base });
    tab = "transactions";
    await refreshTable();
    status("Data staged. Prepare and commit in Transactions.");
  }, "Stage upload");
};

$("cdc-ingest").onclick = () => {
  if (!info) return;
  const sampleRow = {};
  info.columns.forEach((c) => {
    sampleRow[c.name] = c.logical_type === "int64" ? 999999 : c.logical_type === "double" ? 42.5 : c.logical_type === "boolean" ? true : "cdc-sample";
  });
  const ta = el("textarea");
  ta.value = JSON.stringify([{ op: "c", after: sampleRow }], null, 2);
  const k = nonce(), base = info.table.revision;
  modal("CDC envelope ingestion", [el("p", "Ingest Debezium-style CDC envelopes ({op: 'c'|'u'|'r', after: {...}}) directly into an atomic ATF-1 commit.", "detail"), label("CDC events (JSON array)", ta)], async () => {
    const res = await api("/cdc", { table_id: tid, events: JSON.parse(ta.value), key: k, expected_revision: base });
    await loadCatalogSidebar();
    await refreshTable();
    status(`CDC ingested ${res.events_ingested} event(s)`);
  }, "Ingest CDC");
};

function openAddRuleModal() {
  const name = input("", "text", "");
  const kind = select("", ["not_null", "unique", "min_value", "max_value", "row_count_change_pct"]);
  const col = select("", [{ label: "Table level (drift only)", value: "" }, ...info.columns.map((c) => ({ label: `${c.name} (f_${c.field_id})`, value: String(c.field_id) }))]);
  const thr = input("", "number", "0");
  modal("Create quality rule", [label("Rule name", name), label("Rule kind", kind), label("Column", col), label("Threshold", thr)], async () => {
    const body = { table_id: tid, name: name.value.trim(), kind: kind.value, threshold: Number(thr.value || 0) };
    if (kind.value !== "row_count_change_pct") body.field_id = Number(col.value);
    await api("/quality/rules", body);
    await renderTableTab();
    status("Quality rule added");
  });
}

function openAddPolicyModal() {
  const col = select("", info.columns.map((c) => ({ label: `${c.name} (f_${c.field_id})`, value: String(c.field_id) })));
  const principal = input("", "text", "analyst");
  const action = select("", ["redact", "null", "deny"]);
  modal("Set column access policy", [label("Column", col), label("Principal", principal), label("Action", action)], async () => {
    await api("/policies", { table_id: tid, field_id: Number(col.value), principal: principal.value.trim(), action: action.value });
    await renderTableTab();
    status("Policy saved");
  });
}

function openPolicyBundleModal() {
  const tblSel = select("", allTables.map((t) => ({ label: `${t.dataset_name} / ${t.table_name}`, value: t.table_id })));
  const ta = el("textarea");
  ta.value = JSON.stringify([{ column: "email", principal: "analyst", action: "redact" }], null, 2);
  modal("Apply policy-as-code bundle", [el("p", "Paste declarative policy rules as JSON.", "detail"), label("Target table", tblSel), label("Rules JSON", ta)], async () => {
    await api("/policies/bundle", { table_id: tblSel.value, rules: JSON.parse(ta.value) });
    await renderGlobalGovernance();
    status("Policy bundle applied");
  }, "Apply bundle");
}

function openAddLineageModal() {
  const srcSel = select("", allTables.map((t) => ({ label: `${t.dataset_name} / ${t.table_name}`, value: t.table_id })));
  const dstSel = select("", allTables.map((t) => ({ label: `${t.dataset_name} / ${t.table_name}`, value: t.table_id })));
  if (allTables.length > 1) dstSel.selectedIndex = 1;
  const sFid = input("", "number", "1");
  const tFid = input("", "number", "1");
  modal("Add lineage edge", [
    add(el("div", undefined, "form-2"), label("Source table", srcSel), label("Target table", dstSel)),
    add(el("div", undefined, "form-2"), label("Source field ID", sFid), label("Target field ID", tFid)),
  ], async () => {
    const srcInfo = await api("/tables/" + srcSel.value);
    const dstInfo = await api("/tables/" + dstSel.value);
    await api("/lineage", {
      source_table_id: srcSel.value,
      source_snapshot_id: srcInfo.snapshot.id,
      target_table_id: dstSel.value,
      target_snapshot_id: dstInfo.snapshot.id,
      field_mapping: [{ source_field_id: Number(sFid.value), target_field_id: Number(tFid.value) }],
    });
    await renderGlobalGovernance();
    status("Lineage edge declared");
  });
}

function openErasureModal() {
  const tblSel = select("", allTables.map((t) => ({ label: `${t.dataset_name} / ${t.table_name}`, value: t.table_id })));
  const fid = input("", "number", "1");
  const rawVal = input("", "text", "");
  rawVal.placeholder = "Optional: type value to SHA-256 hash in browser";
  const fp = input("", "text", "");
  fp.placeholder = "64-char hex SHA-256 fingerprint";
  rawVal.oninput = async () => {
    if (!rawVal.value) return;
    const buf = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(rawVal.value));
    fp.value = [...new Uint8Array(buf)].map((b) => b.toString(16).padStart(2, "0")).join("");
  };
  modal("Create erasure request", [
    el("p", "Only the SHA-256 fingerprint is submitted; reads across the root and derived tables are held immediately until Execute & Verify completes.", "detail"),
    label("Root table", tblSel),
    label("Field ID", fid),
    label("Hash helper (stays in browser)", rawVal),
    label("SHA-256 fingerprint", fp),
  ], async () => {
    await api("/erasure", { table_id: tblSel.value, field_id: Number(fid.value), subject_fingerprint: fp.value.trim().toLowerCase() });
    await loadCatalogSidebar();
    await renderGlobalGovernance();
    status("Erasure request created (table held pending verify)");
  }, "Submit hold");
}

// Boot
(async () => {
  try {
    session = await api("/me");
    await start();
  } catch {
    showLogin();
  }
})();
