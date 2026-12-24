/* =====================================================================
   Charts — thư viện biểu đồ SVG nhỏ, không phụ thuộc bên ngoài.
   Quy ước: cột/thanh <= 24px, đầu dữ liệu bo 4px, vuông ở baseline;
   đường 2px; lưới hairline; tooltip khi hover VÀ khi focus bàn phím;
   mỗi biểu đồ có "bảng dữ liệu" thay thế (accessibility).
   ===================================================================== */
window.Charts = (function () {
  const NS = "http://www.w3.org/2000/svg";
  const nf = new Intl.NumberFormat("en-US");
  const cf = new Intl.NumberFormat("en-US", { notation: "compact", maximumFractionDigits: 1 });

  /* ---------- định dạng số ---------- */
  const F = {
    int: v => (v == null || isNaN(v)) ? "–" : nf.format(Math.round(v)),
    usd: v => (v == null || isNaN(v)) ? "–" : "$" + nf.format(Math.round(v)),
    compact: v => (v == null || isNaN(v)) ? "–" : cf.format(v),
    usdCompact: v => (v == null || isNaN(v)) ? "–" : "$" + cf.format(v),
    pct: v => (v == null || isNaN(v)) ? "–" : (v * 100).toFixed(1) + "%",
    dec: (d) => v => (v == null || isNaN(v)) ? "–" : Number(v).toFixed(d),
    miles: v => (v == null || isNaN(v)) ? "–" : nf.format(Math.round(v)) + " dặm",
  };
  // Nhãn trục: đầy đủ dưới 10.000, rút gọn từ 10K trở lên — một kiểu cho cả trục
  function axisFmt(values, prefix = "") {
    const big = Math.max(...values.map(Math.abs)) >= 10000;
    return v => prefix + (big ? cf.format(v) : nf.format(v));
  }

  /* ---------- DOM helpers ---------- */
  function s(tag, attrs, parent) {
    const e = document.createElementNS(NS, tag);
    for (const k in attrs) if (attrs[k] != null) e.setAttribute(k, attrs[k]);
    if (parent) parent.appendChild(e);
    return e;
  }
  function h(tag, attrs, parent, text) {
    const e = document.createElement(tag);
    for (const k in attrs || {}) {
      if (attrs[k] == null || attrs[k] === false) continue;
      if (k === "class") e.className = attrs[k]; else e.setAttribute(k, attrs[k] === true ? "" : attrs[k]);
    }
    if (text != null) e.textContent = text;
    if (parent) parent.appendChild(e);
    return e;
  }
  function text(parent, x, y, str, cls, attrs = {}) {
    const t = s("text", Object.assign({ x, y, class: cls }, attrs), parent);
    t.textContent = str;
    return t;
  }
  const canvas = document.createElement("canvas").getContext("2d");
  function measure(str, size = 12.5, weight = 400) {
    canvas.font = `${weight} ${size}px system-ui, -apple-system, "Segoe UI", sans-serif`;
    return canvas.measureText(String(str)).width;
  }
  function fitText(str, maxW, size = 12.5) {
    str = String(str);
    if (measure(str, size) <= maxW) return str;
    while (str.length > 1 && measure(str + "…", size) > maxW) str = str.slice(0, -1);
    return str + "…";
  }

  /* ---------- thang đo ---------- */
  function niceTicks(min, max, count = 5) {
    if (!isFinite(min) || !isFinite(max)) return [0, 1];
    if (max === min) max = min + 1;
    const raw = (max - min) / count;
    const mag = Math.pow(10, Math.floor(Math.log10(raw)));
    const r = raw / mag;
    const step = (r >= 7.5 ? 10 : r >= 3.5 ? 5 : r >= 1.5 ? 2 : 1) * mag;
    const out = [];
    for (let v = Math.floor(min / step) * step; v <= Math.ceil(max / step) * step + step / 2; v += step) {
      out.push(+v.toFixed(10));
    }
    return out;
  }
  const lin = (d0, d1, r0, r1) => v => r0 + (r1 - r0) * ((v - d0) / ((d1 - d0) || 1));

  /* ---------- theme & màu ---------- */
  function isDark() {
    const t = document.documentElement.getAttribute("data-theme");
    return t ? t === "dark" : matchMedia("(prefers-color-scheme: dark)").matches;
  }
  const RAMP = {
    light: ["#cce3fd", "#9dc8f7", "#6aabf1", "#338ced", "#2370cd", "#1757ac", "#0e3d7e"],
    dark: ["#0e3d7e", "#0f4a96", "#1757ac", "#2370cd", "#338ced", "#6aabf1", "#9dc8f7"],
  };
  const ORDINAL = { light: ["#84b9f3", "#519ced", "#2370cd", "#1757ac"], dark: ["#9dc8f7", "#6aabf1", "#338ced", "#2370cd"] };
  function ramp() { return RAMP[isDark() ? "dark" : "light"]; }
  function ordinal(i, n) {
    const r = ORDINAL[isDark() ? "dark" : "light"];
    return r[Math.round((i / Math.max(1, n - 1)) * (r.length - 1))];
  }
  function rampColor(v, min, max) {
    const r = ramp();
    if (v == null || isNaN(v)) return null;
    const t = (v - min) / ((max - min) || 1);
    return r[Math.max(0, Math.min(r.length - 1, Math.floor(t * r.length)))];
  }
  /* Phân lớp theo phân vị: 7 nhóm có số ô bằng nhau — giá trị ngoại lai không làm nhạt cả bản đồ */
  function quantileScale(vals) {
    const r = ramp(), sorted = vals.slice().sort((a, b) => a - b);
    const breaks = r.map((_, i) => sorted[Math.floor((i + 1) * sorted.length / r.length) - 1]);
    const color = v => {
      if (v == null || isNaN(v)) return null;
      const i = breaks.findIndex(b => v <= b);
      return r[i < 0 ? r.length - 1 : i];
    };
    return { color, breaks, min: sorted[0], max: sorted[sorted.length - 1] };
  }
  function luminance(hex) {
    const c = [1, 3, 5].map(i => parseInt(hex.slice(i, i + 2), 16) / 255)
      .map(x => x <= 0.03928 ? x / 12.92 : Math.pow((x + 0.055) / 1.055, 2.4));
    return 0.2126 * c[0] + 0.7152 * c[1] + 0.0722 * c[2];
  }
  // chữ trong ô màu: trắng hoặc gần đen, chọn theo độ tương phản cao hơn
  function inkFor(hex) {
    const L = luminance(hex);
    return (1.05 / (L + 0.05)) >= ((L + 0.05) / 0.05) ? "#ffffff" : "#0b0b0b";
  }

  /* ---------- hình thanh bo đầu ---------- */
  function hBarPath(x, y, w, hgt, r = 4) {
    r = Math.min(r, w / 2, hgt / 2);
    if (w <= 0) return "";
    return `M${x},${y}H${x + w - r}A${r},${r} 0 0 1 ${x + w},${y + r}V${y + hgt - r}A${r},${r} 0 0 1 ${x + w - r},${y + hgt}H${x}Z`;
  }
  function vBarPath(x, y, w, hgt, r = 4) {   // y = đỉnh, baseline ở y + hgt
    r = Math.min(r, w / 2, hgt);
    if (hgt <= 0) return "";
    return `M${x},${y + hgt}V${y + r}A${r},${r} 0 0 1 ${x + r},${y}H${x + w - r}A${r},${r} 0 0 1 ${x + w},${y + r}V${y + hgt}Z`;
  }

  /* ---------- tooltip ---------- */
  const tip = () => document.getElementById("viz-tooltip");
  function showTip(x, y, title, rows) {
    const t = tip();
    t.replaceChildren();
    if (title) h("div", { class: "tt-title" }, t, title);
    for (const r of rows) {
      const row = h("div", { class: "tt-row" }, t);
      if (r.color) { const k = h("i", { class: "tt-key" }, row); k.style.background = r.color; }
      h("b", null, row, r.value);
      if (r.label) h("span", null, row, r.label);
    }
    t.hidden = false;
    const tw = t.offsetWidth, th = t.offsetHeight;
    let left = x + 14, top = y - th - 10;
    if (left + tw > window.innerWidth - 8) left = x - tw - 14;
    if (top < 8) top = y + 16;
    t.style.left = Math.max(8, left) + "px";
    t.style.top = top + "px";
  }
  function showTipAt(el, title, rows) {
    const r = el.getBoundingClientRect();
    showTip(r.left + r.width / 2, r.top, title, rows);
  }
  function hideTip() { const t = tip(); if (t) t.hidden = true; }
  window.addEventListener("scroll", hideTip, { passive: true });

  function bindTip(el, title, rows, anchor) {
    el.addEventListener("pointermove", e => showTip(e.clientX, e.clientY, title(), rows()));
    el.addEventListener("pointerleave", hideTip);
    el.addEventListener("focus", () => showTipAt(anchor || el, title(), rows()));
    el.addEventListener("blur", hideTip);
  }

  /* ---------- bảng dữ liệu ---------- */
  function table(parent, { columns, rows, caption }) {
    const wrap = h("div", { class: "table-wrap" }, parent);
    const t = h("table", { class: "data" }, wrap);
    if (caption) h("caption", null, t, caption);
    const tr = h("tr", null, h("thead", null, t));
    columns.forEach(c => h("th", { scope: "col", class: c.align === "r" ? "r" : null }, tr, c.label));
    const tb = h("tbody", null, t);
    rows.forEach(r => {
      const row = h("tr", { class: r.__best ? "is-best" : null }, tb);
      columns.forEach(c => {
        const td = h("td", { class: c.align === "r" ? "r" : null }, row);
        const v = c.render ? c.render(r) : (c.fmt ? c.fmt(r[c.key]) : r[c.key]);
        if (v instanceof Node) td.appendChild(v); else td.textContent = v == null ? "–" : v;
      });
    });
    return wrap;
  }

  /* ---------- khung thẻ biểu đồ ---------- */
  function card(parent, o) {
    const fig = h("figure", { class: `card ${o.cls || ""}` }, parent);
    fig.style.margin = "0";
    const head = h("div", { class: "card-head" }, fig);
    const hd = h("div", null, head);
    h("h3", { class: "card-title" }, hd, o.title);
    if (o.subtitle) h("p", { class: "card-sub" }, hd, o.subtitle);
    const body = h("div", { class: "viz", role: "group", "aria-label": o.ariaLabel || o.title }, fig);
    let tableHost = null;
    if (o.table) {
      const btn = h("button", { class: "btn btn-ghost btn-sm chart-toggle", type: "button", "aria-pressed": "false" }, head);
      const setLabel = (isTable) => {
        btn.replaceChildren();
        const ic = s("svg", { class: "icon" }, btn); s("use", { href: isTable ? "#i-bar" : "#i-table" }, ic);
        btn.appendChild(document.createTextNode(isTable ? "Xem biểu đồ" : "Xem bảng"));
        btn.setAttribute("aria-pressed", String(isTable));
      };
      setLabel(false);
      tableHost = h("div", { hidden: true }, fig);
      btn.addEventListener("click", () => {
        const toTable = tableHost.hidden;
        if (toTable && !tableHost.firstChild) table(tableHost, o.table());
        tableHost.hidden = !toTable;
        body.hidden = toTable;
        if (legendHost) legendHost.hidden = toTable;
        setLabel(toTable);
        if (!toTable) { lastW = 0; render(); }
      });
    }
    let legendHost = null;
    if (o.legend) {
      legendHost = h("div", { class: "viz-legend" }, fig);
      o.legend.forEach(it => {
        const sp = h("span", null, legendHost);
        const i = h("i", { class: it.type === "swatch" ? "sw" : null }, sp);
        i.style.background = it.color;
        sp.appendChild(document.createTextNode(it.label));
      });
    }
    if (o.foot) h("figcaption", { class: "card-foot" }, fig, o.foot);
    let lastW = 0;
    function render() {
      const w = Math.floor(body.clientWidth);
      if (!w || w === lastW) return;
      lastW = w;
      body.replaceChildren();
      hideTip();
      o.draw(body, w);
    }
    new ResizeObserver(render).observe(body);
    return fig;
  }

  /* ---------- 1. Thanh ngang xếp hạng ---------- */
  function hbar(host, width, o) {
    const data = o.data, fmt = o.format || F.int;
    const rowH = o.rowH || 30, barH = Math.min(o.barH || 14, 24);
    const labels = data.map(o.label), values = data.map(o.value);
    const labelW = Math.min(Math.max(...labels.map(l => measure(l))) + 14, width * 0.42);
    const valueW = Math.max(...values.map(v => measure(fmt(v), 12, 600))) + 12;
    const plotW = Math.max(40, width - labelW - valueW);
    const max = o.max != null ? o.max : Math.max(...values, 0);
    const H = data.length * rowH;
    const svg = s("svg", { width, height: H, viewBox: `0 0 ${width} ${H}` }, host);
    data.forEach((d, i) => {
      const y = i * rowH, v = values[i];
      const w = v > 0 ? Math.max(2, plotW * v / (max || 1)) : 0;
      const g = s("g", { class: "row", tabindex: 0, role: "img", "aria-label": `${labels[i]}: ${fmt(v)}` }, svg);
      s("rect", { class: "hit", x: 0, y, width, height: rowH }, g);
      text(g, labelW - 10, y + rowH / 2, fitText(labels[i], labelW - 12), "lbl", { "text-anchor": "end", "dominant-baseline": "central" });
      const bar = s("path", { class: "mark", d: hBarPath(labelW, y + (rowH - barH) / 2, w, barH) }, g);
      bar.style.fill = o.color ? o.color(d, i) : "var(--series-1)";
      text(g, labelW + w + 6, y + rowH / 2, fmt(v), "val", { "dominant-baseline": "central" });
      bindTip(g, () => labels[i], () => o.tip ? o.tip(d) : [{ value: fmt(v), label: o.valueLabel || "" }], bar);
    });
    s("line", { class: "baseline", x1: labelW + 0.5, x2: labelW + 0.5, y1: 0, y2: H }, svg);
  }

  /* ---------- 2. Cột đứng (histogram / theo nhóm có thứ tự) ---------- */
  function column(host, width, o) {
    const data = o.data, yFmt = o.format || F.int, xl = data.map(o.x), ys = data.map(o.y);
    const height = o.height || 240;
    const max = Math.max(...ys, 0);
    const tks = niceTicks(0, max, 4);
    const tf = axisFmt(tks, o.yPrefix || "");
    const m = { t: 22, r: 8, b: 30, l: Math.max(...tks.map(t => measure(tf(t), 11.5))) + 10 };
    const pw = width - m.l - m.r, ph = height - m.t - m.b;
    const y = lin(0, tks[tks.length - 1], ph, 0);
    const band = pw / data.length, cw = Math.max(1, Math.min(24, band - 2));
    const svg = s("svg", { width, height, viewBox: `0 0 ${width} ${height}` }, host);
    const g0 = s("g", { transform: `translate(${m.l},${m.t})` }, svg);
    tks.forEach(t => {
      s("line", { class: t === 0 ? "baseline" : "gridline", x1: 0, x2: pw, y1: Math.round(y(t)) + .5, y2: Math.round(y(t)) + .5 }, g0);
      text(g0, -8, y(t), tf(t), "tick", { "text-anchor": "end", "dominant-baseline": "central" });
    });
    const avgLabel = Math.max(...xl.map(l => measure(l, 11.5))) + 8;
    const every = Math.max(1, Math.ceil(avgLabel / band));
    const iMax = ys.indexOf(max);
    data.forEach((d, i) => {
      const x = i * band + (band - cw) / 2, v = ys[i];
      const g = s("g", { class: "row", tabindex: 0, role: "img", "aria-label": `${xl[i]}: ${yFmt(v)}` }, g0);
      s("rect", { class: "hit", x: i * band, y: 0, width: band, height: ph }, g);
      const bar = s("path", { class: "mark", d: vBarPath(x, y(v), cw, ph - y(v)) }, g);
      bar.style.fill = o.color ? o.color(d, i) : "var(--series-1)";
      if (i % every === 0) text(g0, x + cw / 2, ph + 18, xl[i], "tick", { "text-anchor": "middle" });
      if (i === iMax && o.labelMax !== false) text(g0, x + cw / 2, y(v) - 6, yFmt(v), "val", { "text-anchor": "middle" });
      bindTip(g, () => (o.tipTitle ? o.tipTitle(d) : xl[i]), () => o.tip ? o.tip(d) : [{ value: yFmt(v), label: o.valueLabel || "" }], bar);
    });
    if (o.refX) {   // đường tham chiếu dọc (vd. trung vị), vị trí theo chỉ số cột (có thể lẻ)
      const rx = o.refX.index * band + band / 2;
      s("line", { class: "refline", x1: rx, x2: rx, y1: 0, y2: ph }, g0);
      const lbl = `${o.refX.label} ${o.refX.value}`;
      const anchorEnd = rx + measure(lbl, 12) + 8 > pw;
      text(g0, anchorEnd ? rx - 6 : rx + 6, 2, lbl, "lbl-2", { "text-anchor": anchorEnd ? "end" : "start", "dominant-baseline": "hanging" });
    }
  }

  /* ---------- 3. Đường (nhiều chuỗi, crosshair) ---------- */
  function line(host, width, o) {
    const series = o.series.filter(se => se.points.length);
    const xFmt = o.xFormat || F.int, yFmt = o.format || F.int, height = o.height || 260;
    const xs = [...new Set(series.flatMap(se => se.points.map(p => p.x)))].sort((a, b) => a - b);
    const allY = series.flatMap(se => se.points.map(p => p.y));
    const yt = niceTicks(o.yZero === false ? Math.min(...allY) : 0, Math.max(...allY), 4);
    const tf = axisFmt(yt, o.yPrefix || "");
    const emph = series.filter(se => se.emphasis !== false);
    const endLabels = o.endLabels !== false && emph.length >= 1 && emph.length <= 2 && series.length > 1;
    const rEnd = endLabels ? Math.max(...emph.map(se => measure(se.name, 12.5, 600))) + 14 : 12;
    const m = { t: o.marker ? 28 : 12, r: rEnd, b: 30, l: Math.max(...yt.map(t => measure(tf(t), 11.5))) + 10 };
    const pw = width - m.l - m.r, ph = height - m.t - m.b;
    const x = lin(xs[0], xs[xs.length - 1], 0, pw), y = lin(yt[0], yt[yt.length - 1], ph, 0);
    const svg = s("svg", { width, height, viewBox: `0 0 ${width} ${height}` }, host);
    const g0 = s("g", { transform: `translate(${m.l},${m.t})` }, svg);
    yt.forEach(t => {
      s("line", { class: t === yt[0] ? "baseline" : "gridline", x1: 0, x2: pw, y1: Math.round(y(t)) + .5, y2: Math.round(y(t)) + .5 }, g0);
      text(g0, -8, y(t), tf(t), "tick", { "text-anchor": "end", "dominant-baseline": "central" });
    });
    const xt = o.xTicks || niceTicks(xs[0], xs[xs.length - 1], Math.max(2, Math.floor(pw / 80))).filter(v => v >= xs[0] && v <= xs[xs.length - 1]);
    xt.forEach(t => text(g0, x(t), ph + 18, xFmt(t), "tick", { "text-anchor": "middle" }));

    const ordered = [...series.filter(se => se.emphasis === false), ...emph];
    ordered.forEach(se => {
      const pts = se.points.slice().sort((a, b) => a.x - b.x);
      const d = pts.map((p, i) => `${i ? "L" : "M"}${x(p.x).toFixed(1)},${y(p.y).toFixed(1)}`).join("");
      if (o.area && se.emphasis !== false && emph.length === 1) {
        const a = s("path", { d: `${d}L${x(pts[pts.length - 1].x)},${ph}L${x(pts[0].x)},${ph}Z` }, g0);
        a.style.fill = "var(--series-1-wash)";
      }
      const p = s("path", { d, fill: "none", "stroke-width": se.emphasis === false ? 1.5 : 2, "stroke-linejoin": "round", "stroke-linecap": "round" }, g0);
      p.style.stroke = se.emphasis === false ? "var(--deemph)" : (se.color || "var(--series-1)");
      if (endLabels && se.emphasis !== false) {
        const last = pts[pts.length - 1];
        text(g0, x(last.x) + 8, y(last.y), se.name, "lbl", { "dominant-baseline": "central", "font-weight": 600 });
      }
    });
    if (o.marker) {   // điểm nổi bật (vd. "Xe của bạn")
      const mx = x(o.marker.x), my = y(o.marker.y);
      const c = s("circle", { cx: mx, cy: my, r: 6, "stroke-width": 2 }, g0);
      c.style.fill = "var(--text)"; c.style.stroke = "var(--surface)";
      const lbl = `${o.marker.label}: ${yFmt(o.marker.y)}`;
      const lw = measure(lbl, 12, 600);
      const lx = Math.min(Math.max(mx, lw / 2), pw - lw / 2);
      text(g0, lx, my - 14, lbl, "val", { "text-anchor": "middle" });
    }

    // crosshair + tooltip liệt kê mọi chuỗi tại X
    const ch = s("line", { class: "crosshair", y1: 0, y2: ph, visibility: "hidden" }, g0);
    const dots = s("g", null, g0);
    const overlay = s("rect", { class: "hit", x: 0, y: 0, width: pw, height: ph, tabindex: 0, role: "img",
      "aria-label": `${o.ariaLabel || "Biểu đồ đường"}. Dùng phím mũi tên trái/phải để xem từng giá trị.` }, g0);
    let idx = -1;
    function show(i, cx, cy) {
      idx = Math.max(0, Math.min(xs.length - 1, i));
      const xv = xs[idx], px = x(xv);
      ch.setAttribute("x1", px); ch.setAttribute("x2", px); ch.setAttribute("visibility", "visible");
      dots.replaceChildren();
      const rows = [];
      ordered.slice().reverse().forEach(se => {
        const p = se.points.find(q => q.x === xv);
        if (!p) return;
        const col = se.emphasis === false ? "var(--deemph)" : (se.color || "var(--series-1)");
        const c = s("circle", { cx: px, cy: y(p.y), r: 4, "stroke-width": 2 }, dots);
        c.style.fill = col; c.style.stroke = "var(--surface)";
        rows.push({ value: yFmt(p.y), label: se.name, color: col, y: p.y, emph: se.emphasis !== false });
      });
      rows.sort((a, b) => (b.emph - a.emph) || (b.y - a.y));
      const title = (o.tipTitle || xFmt)(xv);
      if (cx != null) showTip(cx, cy, title, rows);
      else { const r = svg.getBoundingClientRect(); showTip(r.left + m.l + px, r.top + m.t + 10, title, rows); }
    }
    function nearest(clientX) {
      const r = svg.getBoundingClientRect(), xv = (clientX - r.left - m.l);
      let best = 0, bd = Infinity;
      xs.forEach((v, i) => { const dd = Math.abs(x(v) - xv); if (dd < bd) { bd = dd; best = i; } });
      return best;
    }
    function hide() { ch.setAttribute("visibility", "hidden"); dots.replaceChildren(); hideTip(); }
    overlay.addEventListener("pointermove", e => show(nearest(e.clientX), e.clientX, e.clientY));
    overlay.addEventListener("pointerleave", hide);
    overlay.addEventListener("focus", () => show(idx < 0 ? xs.length - 1 : idx));
    overlay.addEventListener("blur", hide);
    overlay.addEventListener("keydown", e => {
      if (e.key === "ArrowRight") { show(idx + 1); e.preventDefault(); }
      if (e.key === "ArrowLeft") { show(idx - 1); e.preventDefault(); }
    });
  }

  /* ---------- 4. Phân tán (thật vs dự đoán) ---------- */
  function scatter(host, width, o) {
    const pts = o.points, fmt = o.format || F.usd, height = o.height || 300;
    const lim = o.limit || Math.max(...pts.map(p => Math.max(p.x, p.y)));
    const tk = niceTicks(0, lim, 4); const top = tk[tk.length - 1];
    const tf = axisFmt(tk, "$");
    const m = { t: 12, r: 16, b: 44, l: Math.max(...tk.map(t => measure(tf(t), 11.5))) + 28 };
    const pw = width - m.l - m.r, ph = height - m.t - m.b;
    const x = lin(0, top, 0, pw), y = lin(0, top, ph, 0);
    const svg = s("svg", { width, height, viewBox: `0 0 ${width} ${height}` }, host);
    const g0 = s("g", { transform: `translate(${m.l},${m.t})` }, svg);
    tk.forEach(t => {
      s("line", { class: t === 0 ? "baseline" : "gridline", x1: 0, x2: pw, y1: Math.round(y(t)) + .5, y2: Math.round(y(t)) + .5 }, g0);
      text(g0, -8, y(t), tf(t), "tick", { "text-anchor": "end", "dominant-baseline": "central" });
      text(g0, x(t), ph + 18, tf(t), "tick", { "text-anchor": "middle" });
    });
    text(g0, pw / 2, ph + 38, o.xLabel || "", "lbl-2", { "text-anchor": "middle" });
    text(g0, -m.l + 4, ph / 2, o.yLabel || "", "lbl-2", { "text-anchor": "middle", transform: `rotate(-90 ${-m.l + 10} ${ph / 2})` });
    const clipId = "clip" + Math.random().toString(36).slice(2);
    s("rect", { x: 0, y: 0, width: pw, height: ph }, s("clipPath", { id: clipId }, svg));
    const gp = s("g", { "clip-path": `url(#${clipId})` }, g0);
    pts.forEach(p => {
      const c = s("circle", { cx: x(p.x).toFixed(1), cy: y(p.y).toFixed(1), r: 4 }, gp);
      c.style.fill = "var(--series-1)"; c.style.fillOpacity = "0.3";
    });
    // đường tham chiếu y = x
    s("line", { class: "refline", x1: 0, y1: ph, x2: pw, y2: 0 }, g0);
    text(g0, x(top * 0.7) + 10, y(top * 0.7) + 16, o.refLabel || "Dự đoán đúng (y = x)", "lbl-2", { "text-anchor": "start" });
    const hl = s("circle", { r: 6, "stroke-width": 2, visibility: "hidden" }, g0);
    hl.style.fill = "var(--series-1)"; hl.style.stroke = "var(--surface)";
    const overlay = s("rect", { class: "hit", x: 0, y: 0, width: pw, height: ph }, g0);
    overlay.addEventListener("pointermove", e => {
      const r = svg.getBoundingClientRect(), mx = e.clientX - r.left - m.l, my = e.clientY - r.top - m.t;
      let best = null, bd = 24 * 24;   // vùng bắt điểm 24px
      for (const p of pts) { const dx = x(p.x) - mx, dy = y(p.y) - my, dd = dx * dx + dy * dy; if (dd < bd) { bd = dd; best = p; } }
      if (!best) { hl.setAttribute("visibility", "hidden"); hideTip(); return; }
      hl.setAttribute("cx", x(best.x)); hl.setAttribute("cy", y(best.y)); hl.setAttribute("visibility", "visible");
      showTip(e.clientX, e.clientY, o.tipTitle ? o.tipTitle(best) : "", [
        { value: fmt(best.y), label: o.yShort || "dự đoán" }, { value: fmt(best.x), label: o.xShort || "thực tế" }]);
    });
    overlay.addEventListener("pointerleave", () => { hl.setAttribute("visibility", "hidden"); hideTip(); });
  }

  /* ---------- 5. Heatmap ---------- */
  function heatmap(host, width, o) {
    const rows = o.rows, cols = o.cols, fmt = o.format || F.usd;
    const vals = []; rows.forEach(r => cols.forEach(c => { const v = o.get(r, c); if (v != null) vals.push(v); }));
    const q = quantileScale(vals);
    const rl = rows.map(o.rowLabel || String), cl = cols.map(o.colLabel || String);
    const labelW = Math.min(Math.max(...rl.map(l => measure(l))) + 12, width * 0.3);
    const cell = Math.max(18, Math.min(72, (width - labelW) / cols.length));
    const headH = Math.min(110, Math.max(...cl.map(c => measure(c, 11.5))) * 0.72 + 20), cellH = 28;
    const H = headH + rows.length * cellH;
    const svg = s("svg", { width, height: H, viewBox: `0 0 ${width} ${H}` }, host);
    cl.forEach((c, j) => {
      const cx = labelW + j * cell + cell / 2;
      text(svg, cx, headH - 8, fitText(c, (headH - 12) / 0.72, 11.5), "tick", { "text-anchor": "start", transform: `rotate(-45 ${cx} ${headH - 8})` });
    });
    rows.forEach((r, i) => {
      const yy = headH + i * cellH;
      text(svg, labelW - 8, yy + cellH / 2, fitText(rl[i], labelW - 10), "lbl", { "text-anchor": "end", "dominant-baseline": "central" });
      cols.forEach((c, j) => {
        const v = o.get(r, c);
        const g = s("g", { class: "row", tabindex: v == null ? null : 0, role: "img", "aria-label": `${rl[i]}, ${cl[j]}: ${v == null ? "không có dữ liệu" : fmt(v)}` }, svg);
        const rect = s("rect", { class: "mark", x: labelW + j * cell + 1, y: yy + 1, width: cell - 2, height: cellH - 2, rx: 3 }, g);
        const col = q.color(v);
        rect.style.fill = col || "var(--surface-2)";
        if (v != null) bindTip(g, () => `${rl[i]} · ${cl[j]}`, () => (o.tip ? o.tip(r, c, v) : [{ value: fmt(v) }]), rect);
      });
    });
    scaleLegend(host, q, fmt, o.scaleLabel);
  }

  /* ---------- 6. Bản đồ lưới các bang (tile map) ---------- */
  function tileMap(host, width, o) {
    const T = window.L.TILES, fmt = o.format || F.int;
    const vals = Object.values(o.values).filter(v => v != null);
    const q = quantileScale(vals);
    const size = Math.min(58, Math.floor(width / 12));
    const W = size * 12, H = size * 8;
    const svg = s("svg", { width: W, height: H, viewBox: `0 0 ${W} ${H}` }, host);
    Object.entries(T).forEach(([code, [c, r]]) => {
      const v = o.values[code];
      const name = window.L.STATES[code] || code.toUpperCase();
      const g = s("g", { class: "row", tabindex: v == null ? null : 0, role: "img", "aria-label": `${name}: ${v == null ? "không có dữ liệu" : fmt(v)}` }, svg);
      const rect = s("rect", { class: "mark", x: c * size + 1, y: r * size + 1, width: size - 2, height: size - 2, rx: 4 }, g);
      const col = q.color(v);
      rect.style.fill = col || "var(--surface-2)";
      const t = text(g, c * size + size / 2, r * size + size / 2, code.toUpperCase(), null,
        { "text-anchor": "middle", "dominant-baseline": "central", "font-size": Math.max(10, size / 4.2), "font-weight": 600 });
      t.style.fill = col ? inkFor(col) : "var(--text-3)";
      t.style.pointerEvents = "none";
      if (v != null) bindTip(g, () => name, () => (o.tip ? o.tip(code, v) : [{ value: fmt(v) }]), rect);
    });
    scaleLegend(host, q, fmt, o.scaleLabel);
  }

  /* Chú giải thang màu: 7 bậc, mỗi bậc là một nhóm phân vị; hover bậc để xem khoảng giá trị */
  function scaleLegend(host, q, fmt, label) {
    const wrap = h("div", { class: "viz-scale" }, host);
    if (label) h("span", null, wrap, label + ":");
    h("span", null, wrap, fmt(q.min));
    const steps = h("span", { class: "steps", role: "list", "aria-label": "Thang màu theo nhóm phân vị" }, wrap);
    ramp().forEach((c, i) => {
      const lo = i ? q.breaks[i - 1] : q.min, hi = q.breaks[i];
      const it = h("i", { role: "listitem", title: `${fmt(lo)} – ${fmt(hi)}`, "aria-label": `Bậc ${i + 1}: ${fmt(lo)} – ${fmt(hi)}` }, steps);
      it.style.background = c;
    });
    h("span", null, wrap, fmt(q.max));
    h("span", { class: "viz-scale-note" }, wrap, "· mỗi bậc màu ≈ 1/7 số ô");
  }

  /* ---------- 7. Vị trí giá trên khoảng thị trường ---------- */
  function rangeFigure(host, width, o) {
    const fmt = o.format || F.usd;
    const lo = Math.min(o.p25, o.value) * 0.85, hi = Math.max(o.p75, o.value) * 1.12;
    const height = 92, padX = 8;
    const x = lin(lo, hi, padX, width - padX);
    const svg = s("svg", { width, height, viewBox: `0 0 ${width} ${height}`, role: "img",
      "aria-label": `Giá dự đoán ${fmt(o.value)}; 50% xe tương tự có giá từ ${fmt(o.p25)} đến ${fmt(o.p75)}, trung vị ${fmt(o.median)}` }, host);
    const ty = 44;
    const track = s("rect", { x: padX, y: ty - 4, width: width - 2 * padX, height: 8, rx: 4 }, svg);
    track.style.fill = "var(--accent-soft)";
    const band = s("rect", { x: x(o.p25), y: ty - 4, width: Math.max(4, x(o.p75) - x(o.p25)), height: 8, rx: 4 }, svg);
    band.style.fill = "var(--series-1)";
    const md = s("line", { x1: x(o.median), x2: x(o.median), y1: ty - 10, y2: ty + 10, "stroke-width": 2 }, svg);
    md.style.stroke = "var(--text-2)";
    const c = s("circle", { cx: x(o.value), cy: ty, r: 8, "stroke-width": 3 }, svg);
    c.style.fill = "var(--text)"; c.style.stroke = "var(--surface)";
    const vl = `Giá dự đoán ${fmt(o.value)}`;
    const vw = measure(vl, 12, 600);
    text(svg, Math.min(Math.max(x(o.value), vw / 2), width - vw / 2), ty - 18, vl, "val", { "text-anchor": "middle" });
    text(svg, x(o.p25), ty + 26, `P25 ${fmt(o.p25)}`, "lbl-2", { "text-anchor": x(o.p25) < 60 ? "start" : "middle" });
    text(svg, x(o.p75), ty + 26, `P75 ${fmt(o.p75)}`, "lbl-2", { "text-anchor": x(o.p75) > width - 60 ? "end" : "middle" });
    const ml = `Trung vị ${fmt(o.median)}`;
    text(svg, x(o.median), ty + 42, ml, "lbl-2", { "text-anchor": "middle" });
  }

  /* ---------- 8. Biểu đồ chấm: mỗi hàng một nhóm, mỗi chấm một lần đo, vạch đậm = trung bình ---------- */
  function strip(host, width, o) {
    const groups = o.groups, fmt = o.format || F.dec(3), rowH = 44;
    const all = groups.flatMap(g => g.points.map(p => p.value));
    const pad = (Math.max(...all) - Math.min(...all)) * 0.15 || 0.01;
    const tk = niceTicks(Math.min(...all) - pad, Math.max(...all) + pad, 5);
    const labelW = Math.min(Math.max(...groups.map(g => measure(g.label, 12.5, 600))) + 16, width * 0.35);
    const m = { t: 8, r: 16, b: 28, l: labelW };
    const pw = width - m.l - m.r, H = m.t + groups.length * rowH + m.b;
    const x = lin(tk[0], tk[tk.length - 1], 0, pw);
    const svg = s("svg", { width, height: H, viewBox: `0 0 ${width} ${H}` }, host);
    const g0 = s("g", { transform: `translate(${m.l},${m.t})` }, svg);
    const ph = groups.length * rowH;
    tk.forEach(t => {
      s("line", { class: "gridline", x1: Math.round(x(t)) + .5, x2: Math.round(x(t)) + .5, y1: 0, y2: ph }, g0);
      text(g0, x(t), ph + 18, fmt(t), "tick", { "text-anchor": "middle" });
    });
    groups.forEach((grp, i) => {
      const cy = i * rowH + rowH / 2;
      const col = grp.emphasis === false ? "var(--deemph)" : "var(--series-1)";
      text(svg, labelW - 12, m.t + cy, fitText(grp.label, labelW - 14), "lbl", { "text-anchor": "end", "dominant-baseline": "central", "font-weight": 600 });
      const vals = grp.points.map(p => p.value);
      const lo = Math.min(...vals), hi = Math.max(...vals);
      const range = s("line", { x1: x(lo), x2: x(hi), y1: cy, y2: cy, "stroke-width": 2 }, g0);
      range.style.stroke = col; range.style.strokeOpacity = "0.35";
      grp.points.forEach(p => {
        const g = s("g", { class: "row", tabindex: 0, role: "img", "aria-label": `${grp.label}, ${p.label}: ${fmt(p.value)}` }, g0);
        s("rect", { class: "hit", x: x(p.value) - 12, y: cy - 12, width: 24, height: 24 }, g);
        const c = s("circle", { class: "mark", cx: x(p.value), cy, r: 5, "stroke-width": 2 }, g);
        c.style.fill = col; c.style.stroke = "var(--surface)";
        bindTip(g, () => grp.label, () => [{ value: fmt(p.value), label: p.label }], c);
      });
      const mean = vals.reduce((a, b) => a + b, 0) / vals.length;
      const mk = s("line", { x1: x(mean), x2: x(mean), y1: cy - 12, y2: cy + 12, "stroke-width": 2.5 }, g0);
      mk.style.stroke = "var(--text)";
      text(g0, x(mean), cy - 15, `TB ${fmt(mean)}`, "val", { "text-anchor": "middle" });
    });
  }

  return { F, card, table, hbar, column, line, scatter, heatmap, tileMap, rangeFigure, strip, ordinal, isDark, hideTip, measure };
})();
