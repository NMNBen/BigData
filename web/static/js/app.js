/* =====================================================================
   Car Price Insight — ứng dụng một trang (SPA), không framework.
   Router theo hash, gọi REST API FastAPI, vẽ biểu đồ bằng Charts.
   ===================================================================== */
(function () {
  "use strict";
  const C = window.Charts, F = C.F, L = window.L;
  const $ = s => document.querySelector(s);

  /* ------------------------------------------------------------ DOM helper */
  function el(tag, attrs, ...children) {
    const e = document.createElement(tag);
    for (const k in attrs || {}) {
      const v = attrs[k];
      if (v == null || v === false) continue;
      if (k === "class") e.className = v;
      else if (k.startsWith("on") && typeof v === "function") e.addEventListener(k.slice(2), v);
      else if (k === "value") e.value = v;
      else e.setAttribute(k, v === true ? "" : v);
    }
    append(e, children);
    return e;
  }
  function append(e, children) {
    for (const c of children.flat(Infinity)) {
      if (c == null || c === false) continue;
      e.appendChild(c instanceof Node ? c : document.createTextNode(String(c)));
    }
    return e;
  }
  function icon(name, cls) {
    const svg = document.createElementNS("http://www.w3.org/2000/svg", "svg");
    svg.setAttribute("class", "icon" + (cls ? " " + cls : ""));
    svg.setAttribute("aria-hidden", "true");
    const use = document.createElementNS("http://www.w3.org/2000/svg", "use");
    use.setAttribute("href", "#" + name);
    svg.appendChild(use);
    return svg;
  }
  const spinner = () => el("span", { class: "spinner", "aria-hidden": "true" });
  let uid = 0;
  const nextId = p => `${p}-${++uid}`;

  /* --------------------------------------------------------------- tiện ích */
  const bytes = v => {
    if (v == null) return "–";
    const u = ["B", "KB", "MB", "GB", "TB"]; let i = 0;
    while (v >= 1024 && i < u.length - 1) { v /= 1024; i++; }
    return `${v.toFixed(i ? 1 : 0)} ${u[i]}`;
  };
  const dateTime = ts => ts ? new Date(ts).toLocaleString("vi-VN", { hour: "2-digit", minute: "2-digit", day: "2-digit", month: "2-digit" }) : "–";
  const duration = ms => {
    if (ms == null) return "–";
    const s = Math.round(ms / 1000);
    return s < 60 ? `${s} giây` : `${Math.floor(s / 60)} phút ${s % 60} giây`;
  };
  const carName = (m, mo) => `${L.value("manufacturer", m)} ${mo && mo !== "other" ? L.value("model", mo) : ""}`.trim();
  const sum = a => a.reduce((x, y) => x + y, 0);

  /* ------------------------------------------------------------------- API */
  const cache = {};
  async function api(path, opts) {
    if (!opts && cache[path]) return cache[path];
    let r;
    try { r = await fetch(path, opts); }
    catch (e) { throw new Error("Không kết nối được máy chủ web. Kiểm tra container 'web' đang chạy."); }
    let body = null;
    try { body = await r.json(); } catch (e) { /* không phải JSON */ }
    if (!r.ok) {
      let msg = `Lỗi máy chủ (HTTP ${r.status})`;
      if (body && body.detail) msg = typeof body.detail === "string" ? body.detail : body.detail.map(d => d.msg).join("; ");
      const err = new Error(msg); err.status = r.status; throw err;
    }
    if (!opts) cache[path] = body;
    return body;
  }
  const clearCache = () => Object.keys(cache).forEach(k => delete cache[k]);

  /* ------------------------------------------------------------ thông báo */
  function toast(msg, kind = "info") {
    const t = el("div", { class: "toast" + (kind === "error" ? " toast-error" : "") },
      icon(kind === "error" ? "i-alert" : kind === "ok" ? "i-check" : "i-info"), el("span", null, msg));
    $("#toasts").appendChild(t);
    setTimeout(() => t.remove(), 5000);
  }

  /* ------------------------------------------------------ trạng thái hệ thống */
  let health = { status: "loading" };
  let healthTimer = null;
  const STATUS_TEXT = {
    loading: "Đang nạp dữ liệu từ HDFS…",
    ready: "Đã kết nối · dữ liệu sẵn sàng",
    empty: "Chưa có dữ liệu trên HDFS",
    error: "Lỗi đọc dữ liệu HDFS",
    offline: "Mất kết nối máy chủ",
  };
  async function pollHealth() {
    clearTimeout(healthTimer);
    const prev = health.status;
    try {
      health = await (await fetch("/api/health", { cache: "no-store" })).json();
    } catch (e) {
      health = { status: "offline" };
    }
    const box = $("#sys-status");
    box.dataset.state = health.status === "offline" ? "error" : health.status;
    box.querySelector(".sys-text").textContent = STATUS_TEXT[health.status] || health.status;
    $("#data-chip").textContent = health.loaded_at
      ? `Dữ liệu nạp lúc ${new Date(health.loaded_at * 1000).toLocaleTimeString("vi-VN", { hour: "2-digit", minute: "2-digit" })}` : "";
    const btn = $("#reload-btn");
    btn.disabled = health.status === "loading";
    btn.setAttribute("aria-busy", String(health.status === "loading"));

    if (prev !== health.status && prev !== undefined) {
      if (health.status === "ready" && (prev === "loading" || prev === "offline")) {
        clearCache();
        if (reloadRequested) { toast("Đã nạp lại dữ liệu mới nhất từ HDFS.", "ok"); reloadRequested = false; }
        if (current && current.needsData) render();
      } else if (health.status !== "ready" && current && current.needsData) {
        render();
      }
    }
    healthTimer = setTimeout(pollHealth, health.status === "ready" ? 30000 : 3000);
  }
  let reloadRequested = false;
  async function reloadData() {
    try {
      await api("/api/reload", { method: "POST" });
      reloadRequested = true;
      clearCache();
      toast("Đang nạp lại dữ liệu từ HDFS. Trang sẽ tự cập nhật khi xong.");
      health.status = "ready";   // để pollHealth nhận ra chuyển trạng thái
      pollHealth();
    } catch (e) { toast(e.message, "error"); }
  }

  /* ---------------------------------------------------------- khối trạng thái */
  const loadingBlock = (msg = "Đang tải dữ liệu…") => el("div", { class: "loading-block", role: "status" }, spinner(), msg);
  function errorBlock(message, retry) {
    return el("div", { class: "alert alert-error", role: "alert" }, icon("i-alert"),
      el("div", null, el("strong", null, "Không tải được dữ liệu"), el("span", null, message),
        retry ? el("div", { style: "margin-top:12px" }, el("button", { class: "btn btn-secondary btn-sm", type: "button", onclick: retry }, icon("i-refresh"), "Thử lại")) : null));
  }
  function emptyBlock(title, text, code) {
    return el("div", { class: "card" }, el("div", { class: "empty" }, icon("i-database"), el("strong", null, title), el("p", null, text),
      code ? el("pre", { class: "code" }, code) : null));
  }
  function stateGate() {
    if (health.status === "loading")
      return el("div", { class: "card" }, el("div", { class: "loading-block", role: "status" }, spinner(),
        el("div", null, el("strong", null, "Đang nạp kết quả từ HDFS"), el("div", { class: "kpi-note" }, "Spark đọc Parquet/TSV và mô hình MLlib — thường mất 20–60 giây. Trang sẽ tự cập nhật."))));
    if (health.status === "empty")
      return emptyBlock("Chưa có kết quả phân tích trên HDFS", "Hãy chạy pipeline trong container client, sau đó bấm “Tải lại dữ liệu”.",
        "docker compose exec client bash scripts/run_pipeline.sh all");
    if (health.status === "error") return errorBlock(health.error || "Không đọc được HDFS.", () => reloadData());
    if (health.status === "offline") return errorBlock("Máy chủ web không phản hồi.", () => pollHealth());
    return null;
  }

  /* --------------------------------------------------------- thành phần UI */
  function selectField({ label, options, value, onChange, hint, id, required }) {
    id = id || nextId("f");
    const sel = el("select", { class: "select", id, required, "aria-describedby": hint ? id + "-hint" : null },
      options.map(o => el("option", { value: o.value }, o.label)));
    sel.value = value != null ? value : (options[0] && options[0].value);
    if (onChange) sel.addEventListener("change", () => onChange(sel.value));
    return el("div", { class: "field" }, el("label", { for: id }, label), sel,
      hint ? el("span", { class: "hint", id: id + "-hint" }, hint) : null);
  }
  function tabs(parent, items, active, onSelect) {
    const list = el("div", { class: "tabs", role: "tablist", "aria-label": "Chọn nội dung" });
    const panel = el("div", { role: "tabpanel", id: nextId("panel"), tabindex: "-1" });
    const btns = items.map(it => el("button", {
      class: "tab", role: "tab", type: "button", id: "tab-" + it.key, "aria-controls": panel.id,
      "aria-selected": String(it.key === active), tabindex: it.key === active ? "0" : "-1",
      onclick: () => select(it.key, true),
    }, it.label));
    append(list, btns);
    list.addEventListener("keydown", e => {
      const i = btns.indexOf(document.activeElement);
      if (i < 0) return;
      let j = null;
      if (e.key === "ArrowRight") j = (i + 1) % btns.length;
      if (e.key === "ArrowLeft") j = (i - 1 + btns.length) % btns.length;
      if (e.key === "Home") j = 0;
      if (e.key === "End") j = btns.length - 1;
      if (j != null) { e.preventDefault(); btns[j].focus(); select(items[j].key, false); }
    });
    function select(key) {
      btns.forEach((b, k) => {
        const on = items[k].key === key;
        b.setAttribute("aria-selected", String(on)); b.tabIndex = on ? 0 : -1;
        if (on) panel.setAttribute("aria-labelledby", b.id);
      });
      panel.replaceChildren();
      onSelect(key, panel);
    }
    append(parent, [list, panel]);
    select(active);
  }
  function badge(kind, text, ic) {
    return el("span", { class: "badge badge-" + kind }, ic ? icon(ic) : null, text);
  }
  function statusBadge(state, isNode) {
    const s = String(state || "").toUpperCase();
    if (isNode && s === "RUNNING") return badge("good", "Hoạt động", "i-check");
    if (["RUNNING", "IN SERVICE", "NORMAL", "SUCCEEDED", "FINISHED", "ACTIVE"].includes(s)) {
      const lbl = { RUNNING: "Đang chạy", "IN SERVICE": "Hoạt động", NORMAL: "Hoạt động", SUCCEEDED: "Thành công", FINISHED: "Hoàn tất", ACTIVE: "Hoạt động" }[s];
      return badge(s === "RUNNING" ? "accent" : "good", lbl, s === "RUNNING" ? "i-clock" : "i-check");
    }
    if (["ACCEPTED", "NEW", "SUBMITTED", "UNDEFINED", "DECOMMISSIONING"].includes(s))
      return badge("warning", { ACCEPTED: "Đang chờ", NEW: "Mới", SUBMITTED: "Đã gửi", UNDEFINED: "Chưa xác định", DECOMMISSIONING: "Đang gỡ" }[s], "i-clock");
    return badge("critical", { FAILED: "Thất bại", KILLED: "Đã hủy", LOST: "Mất kết nối", UNHEALTHY: "Không ổn định", DEAD: "Ngừng" }[s] || s, "i-x");
  }
  function kpi(label, value, note) {
    return el("div", { class: "kpi" }, el("div", { class: "kpi-label" }, label), el("div", { class: "kpi-value num" }, value),
      note ? el("div", { class: "kpi-note" }, note) : null);
  }
  function sectionTitle(text, id) { return el("h2", { class: "section-title", id }, text); }
  function autoDraw(host, fn) {
    let last = 0;
    const ro = new ResizeObserver(() => {
      const w = Math.floor(host.clientWidth);
      if (!w || w === last) return;
      last = w; host.replaceChildren(); fn(host, w);
    });
    ro.observe(host);
  }

  /* ============================================================ TRANG */

  /* ---------- 1. Tổng quan ---------- */
  async function pageOverview(view) {
    const a = await api("/api/analytics");
    const ov = (a.overview || [])[0];
    if (!ov) return view.appendChild(emptyBlock("Chưa có bảng tổng quan", "Chạy bước analytics của pipeline."));
    const etl = (a.etl_report || []).slice().sort((x, y) => x.step.localeCompare(y.step));
    const raw = etl.length ? etl[0].rows : null;
    const corr = (a.correlation || [])[0] || {};

    view.appendChild(el("section", { class: "card", "aria-labelledby": "hero-l" },
      el("div", { class: "hero" },
        el("div", null,
          el("div", { class: "hero-label", id: "hero-l" }, "Tin rao bán xe đã làm sạch và phân tích"),
          el("div", { class: "hero-value num" }, F.int(ov.listings))),
        el("div", { class: "hero-meta" },
          raw ? `Lọc từ ${F.int(raw)} tin rao thô trên Craigslist (giữ lại ${F.pct(ov.listings / raw)}). ` : "",
          `${ov.manufacturers} hãng xe · ${ov.states} bang của Mỹ · đời xe ${ov.min_year}–${ov.max_year}.`))));

    view.appendChild(el("div", { class: "kpis", style: "margin-top:20px" },
      kpi("Giá trung vị", F.usd(ov.median_price), "50% xe rẻ hơn mức này"),
      kpi("Giá trung bình", F.usd(ov.avg_price), "bị kéo lên bởi xe đắt"),
      kpi("Số dặm trung bình", F.int(ov.avg_odometer), "dặm (miles)"),
      kpi("Tuổi xe trung bình", `${ov.avg_age} năm`, "tính đến năm đăng tin"),
      kpi("Tương quan giá – số dặm", corr.price_vs_odometer != null ? corr.price_vs_odometer.toFixed(2) : "–", "đi càng nhiều, giá càng giảm")));

    view.appendChild(sectionTitle("Luồng xử lý dữ liệu"));
    const steps = [
      ["Thu thập", "Nạp CSV Kaggle lên HDFS, chia block 128 MB, nhân bản 2", "HDFS"],
      ["Làm sạch (ETL)", "Lọc thiếu, ngoại lai, trùng lặp; chuẩn hóa dòng xe", "Spark · Parquet"],
      ["Thống kê phân tán", "Job Java đếm, trung bình, min/max theo 16 chiều", "MapReduce · YARN"],
      ["Phân tích", "Hơn 20 bảng tổng hợp theo hãng, năm, bang…", "Spark SQL"],
      ["Dự đoán giá", "So sánh 3 thuật toán, chọn mô hình tốt nhất", "Spark MLlib"],
    ];
    view.appendChild(el("ol", { class: "pipeline", "aria-label": "5 bước của hệ thống" },
      steps.map(([t, d, tech]) => el("li", null, el("strong", null, t), el("span", null, d), el("div", { class: "tech" }, tech)))));

    view.appendChild(sectionTitle("Điểm chính"));
    const g = el("div", { class: "grid" });
    view.appendChild(g);

    const drawEtl = () => etl.length && C.card(g, {
      cls: "col-6", title: "Dữ liệu qua từng bước làm sạch", subtitle: "Số tin rao còn lại sau mỗi bước ETL",
      draw: (b, w) => C.hbar(b, w, {
        data: etl, label: d => d.step.replace(/^\d+\.\s*/, ""), value: d => d.rows, max: etl[0].rows,
        color: (d, i) => C.ordinal(i, etl.length),
        tip: d => [{ value: F.int(d.rows), label: "tin rao" }, { value: F.pct(d.rows / etl[0].rows), label: "so với dữ liệu thô" }],
      }),
      table: () => ({ columns: [{ label: "Bước", key: "step" }, { label: "Số tin rao", key: "rows", fmt: F.int, align: "r" },
        { label: "Tỷ lệ giữ lại", render: r => F.pct(r.rows / etl[0].rows), align: "r" }], rows: etl }),
    });

    const brands = (a.by_manufacturer || []).slice(0, 10);
    const drawBrands = () =>
    C.card(g, {
      cls: "col-6", title: "10 hãng có nhiều tin rao nhất", subtitle: "Số tin rao sau làm sạch",
      draw: (b, w) => C.hbar(b, w, {
        data: brands, label: d => L.value("manufacturer", d.manufacturer), value: d => d.listings,
        tip: d => [{ value: F.int(d.listings), label: "tin rao" }, { value: F.usd(d.median_price), label: "giá trung vị" }],
      }),
      table: () => ({ columns: [{ label: "Hãng", render: r => L.value("manufacturer", r.manufacturer) },
        { label: "Tin rao", key: "listings", fmt: F.int, align: "r" }, { label: "Giá trung vị", key: "median_price", fmt: F.usd, align: "r" }], rows: brands }),
    });

    const dep = a.depreciation || [];
    const drawDep = () => C.card(g, {
      cls: "col-6", title: "Xe mất giá theo tuổi", subtitle: "Giá trung vị theo số năm tuổi của xe",
      draw: (b, w) => C.line(b, w, {
        series: [{ name: "Giá trung vị", points: dep.map(d => ({ x: d.car_age, y: d.median_price })) }],
        area: true, format: F.usd, yPrefix: "$", xFormat: v => `${v} năm`, tipTitle: v => `Xe ${v} năm tuổi`,
        ariaLabel: "Giá trung vị theo tuổi xe", height: 300,
      }),
      table: () => ({ columns: [{ label: "Tuổi xe", key: "car_age" }, { label: "Tin rao", key: "listings", fmt: F.int, align: "r" },
        { label: "Giá trung vị", key: "median_price", fmt: F.usd, align: "r" }], rows: dep }),
    });

    const seller = (a.by_seller_type || []).filter(d => d.value !== "unknown");
    const drawSeller = () => seller.length && C.card(g, {
      cls: "col-6", title: "Đại lý bán đắt hơn chủ xe", subtitle: "Giá trung vị theo loại người bán",
      draw: (b, w) => C.hbar(b, w, {
        data: seller, label: d => L.value("seller_type", d.value), value: d => d.median_price, format: F.usd, barH: 20, rowH: 40,
        tip: d => [{ value: F.usd(d.median_price), label: "giá trung vị" }, { value: F.int(d.listings), label: "tin rao" }],
      }),
      foot: "Xe ở đại lý thường mới hơn và đã được tân trang, nên giá cao hơn.",
      table: () => ({ columns: [{ label: "Người bán", render: r => L.value("seller_type", r.value) },
        { label: "Tin rao", key: "listings", fmt: F.int, align: "r" }, { label: "Giá trung vị", key: "median_price", fmt: F.usd, align: "r" }], rows: seller }),
    });
    drawBrands(); drawDep(); drawEtl(); drawSeller();
  }

  /* ---------- 2. Thị trường ---------- */
  const market = { tab: "hang-xe", brandMetric: "listings", brandTop: 15, depBrand: null, attr: "condition", stateMetric: "listings" };
  const METRICS = {
    listings: { label: "Số tin rao", fmt: F.int, key: "listings" },
    median_price: { label: "Giá trung vị", fmt: F.usd, key: "median_price" },
    avg_price: { label: "Giá trung bình", fmt: F.usd, key: "avg_price" },
  };

  async function pageMarket(view) {
    const a = await api("/api/analytics");
    tabs(view, [
      { key: "hang-xe", label: "Hãng xe" }, { key: "nam", label: "Năm & khấu hao" },
      { key: "dac-diem", label: "Đặc điểm xe" }, { key: "khu-vuc", label: "Khu vực" }, { key: "gia", label: "Phân phối giá" },
    ], market.tab, (key, panel) => { market.tab = key; MARKET_TABS[key](panel, a); });
  }

  const MARKET_TABS = {
    "hang-xe"(panel, a) {
      const rows = a.by_manufacturer || [];
      const filters = el("div", { class: "filters" });
      const g = el("div", { class: "grid" });
      append(panel, [filters, g]);
      const draw = () => {
        g.replaceChildren();
        const m = METRICS[market.brandMetric];
        const data = rows.slice().sort((x, y) => y[m.key] - x[m.key]).slice(0, market.brandTop);
        C.card(g, {
          cls: "col-7", title: `${m.label} theo hãng xe`, subtitle: `Top ${data.length} hãng, sắp xếp giảm dần`,
          draw: (b, w) => C.hbar(b, w, {
            data, label: d => L.value("manufacturer", d.manufacturer), value: d => d[m.key], format: m.fmt, rowH: data.length <= 15 ? 36 : 28,
            tip: d => [{ value: F.int(d.listings), label: "tin rao" }, { value: F.usd(d.median_price), label: "giá trung vị" },
              { value: F.int(d.avg_odometer), label: "dặm trung bình" }, { value: `${d.avg_age} năm`, label: "tuổi trung bình" }],
          }),
          table: () => ({ columns: [{ label: "Hãng", render: r => L.value("manufacturer", r.manufacturer) },
            { label: "Tin rao", key: "listings", fmt: F.int, align: "r" }, { label: "Giá trung vị", key: "median_price", fmt: F.usd, align: "r" },
            { label: "Giá TB", key: "avg_price", fmt: F.usd, align: "r" }, { label: "Dặm TB", key: "avg_odometer", fmt: F.int, align: "r" }], rows: data }),
        });
        const tm = a.top_models || [];
        const card = el("section", { class: "card col-5" },
          el("div", { class: "card-head" }, el("div", null, el("h3", { class: "card-title" }, "Dòng xe được rao nhiều nhất"),
            el("p", { class: "card-sub" }, "Top 15 dòng xe trên toàn thị trường"))));
        C.table(card, {
          columns: [{ label: "#", render: r => String(tm.indexOf(r) + 1) }, { label: "Dòng xe", render: r => carName(r.manufacturer, r.model) },
            { label: "Tin rao", key: "listings", fmt: F.int, align: "r" }, { label: "Giá TB", key: "avg_price", fmt: F.usd, align: "r" }],
          rows: tm.slice(0, 15),
        });
        g.appendChild(card);
        const mx = a.brand_type_matrix || [];
        if (mx.length) {
          const brandsOrder = [...new Set(rows.map(r => r.manufacturer))].filter(b => mx.some(r => r.manufacturer === b));
          const typeCount = {};
          mx.forEach(r => typeCount[r.type] = (typeCount[r.type] || 0) + r.listings);
          const types = Object.keys(typeCount).sort((x, y) => typeCount[y] - typeCount[x]);
          const idx = {}; mx.forEach(r => idx[r.manufacturer + "|" + r.type] = r);
          C.card(g, {
            cls: "col-12", title: "Giá trung bình theo hãng và kiểu dáng", subtitle: "12 hãng phổ biến nhất · ô trống = dưới 10 tin rao",
            draw: (b, w) => C.heatmap(b, w, {
              rows: brandsOrder, cols: types, get: (r, c) => idx[r + "|" + c] ? idx[r + "|" + c].avg_price : null,
              rowLabel: r => L.value("manufacturer", r), colLabel: c => L.value("type", c), scaleLabel: "Giá trung bình",
              tip: (r, c, v) => [{ value: F.usd(v), label: "giá trung bình" }, { value: F.int(idx[r + "|" + c].listings), label: "tin rao" }],
            }),
            table: () => ({ columns: [{ label: "Hãng", render: r => L.value("manufacturer", r.manufacturer) }, { label: "Kiểu dáng", render: r => L.value("type", r.type) },
              { label: "Tin rao", key: "listings", fmt: F.int, align: "r" }, { label: "Giá TB", key: "avg_price", fmt: F.usd, align: "r" }], rows: mx }),
          });
        }
      };
      append(filters, [
        selectField({ label: "Chỉ số", value: market.brandMetric, onChange: v => { market.brandMetric = v; draw(); },
          options: Object.entries(METRICS).map(([k, m]) => ({ value: k, label: m.label })) }),
        selectField({ label: "Số hãng hiển thị", value: String(market.brandTop), onChange: v => { market.brandTop = +v; draw(); },
          options: [10, 15, 25, 50].map(n => ({ value: String(n), label: n >= 50 ? "Tất cả" : `Top ${n}` })) }),
      ]);
      draw();
    },

    nam(panel, a) {
      const g = el("div", { class: "grid" });
      panel.appendChild(g);
      const yr = (a.by_year || []).filter(d => d.listings >= 30);
      C.card(g, {
        cls: "col-6", title: "Giá trung vị theo năm sản xuất", subtitle: "Chỉ tính các đời xe có từ 30 tin rao",
        draw: (b, w) => C.line(b, w, {
          series: [{ name: "Giá trung vị", points: yr.map(d => ({ x: d.year, y: d.median_price })) }],
          area: true, format: F.usd, yPrefix: "$", xFormat: v => String(v), tipTitle: v => `Đời ${v}`, ariaLabel: "Giá trung vị theo năm sản xuất",
        }),
        table: () => ({ columns: [{ label: "Năm", key: "year" }, { label: "Tin rao", key: "listings", fmt: F.int, align: "r" },
          { label: "Giá trung vị", key: "median_price", fmt: F.usd, align: "r" }, { label: "Dặm TB", key: "avg_odometer", fmt: F.int, align: "r" }], rows: yr }),
      });
      C.card(g, {
        cls: "col-6", title: "Số tin rao theo năm sản xuất", subtitle: "Xe 5–10 năm tuổi chiếm phần lớn thị trường",
        draw: (b, w) => C.column(b, w, { data: yr, x: d => String(d.year), y: d => d.listings, valueLabel: "tin rao", tipTitle: d => `Đời ${d.year}` }),
        table: () => ({ columns: [{ label: "Năm", key: "year" }, { label: "Tin rao", key: "listings", fmt: F.int, align: "r" }], rows: yr }),
      });

      const dep = a.depreciation_by_brand || [];
      const brandTotal = {};
      dep.forEach(d => brandTotal[d.manufacturer] = (brandTotal[d.manufacturer] || 0) + d.listings);
      const brands = Object.keys(brandTotal).sort((x, y) => brandTotal[y] - brandTotal[x]);
      if (!brands.length) return;
      if (!brands.includes(market.depBrand)) market.depBrand = brands[0];
      const holder = el("div", { class: "col-12 stack" });
      g.appendChild(holder);
      const filters = el("div", { class: "filters", style: "margin:0" });
      const cardHost = el("div");
      append(holder, [filters, cardHost]);
      const draw = () => {
        cardHost.replaceChildren();
        const series = brands.map(bn => ({
          name: L.value("manufacturer", bn), emphasis: bn === market.depBrand,
          points: dep.filter(d => d.manufacturer === bn).map(d => ({ x: d.car_age, y: d.avg_price })),
        }));
        C.card(cardHost, {
          title: `Đường khấu hao của ${L.value("manufacturer", market.depBrand)} so với các hãng phổ biến`,
          subtitle: "Giá trung bình theo tuổi xe · 8 hãng nhiều tin rao nhất",
          legend: [{ label: L.value("manufacturer", market.depBrand), color: "var(--series-1)" }, { label: "Các hãng khác", color: "var(--deemph)" }],
          draw: (b, w) => C.line(b, w, { series, format: F.usd, yPrefix: "$", xFormat: v => `${v} năm`, tipTitle: v => `Xe ${v} năm tuổi`, height: 300, ariaLabel: "Khấu hao theo hãng" }),
          table: () => ({ columns: [{ label: "Hãng", render: r => L.value("manufacturer", r.manufacturer) }, { label: "Tuổi xe", key: "car_age" },
            { label: "Tin rao", key: "listings", fmt: F.int, align: "r" }, { label: "Giá TB", key: "avg_price", fmt: F.usd, align: "r" }],
            rows: dep.filter(d => d.manufacturer === market.depBrand) }),
        });
      };
      filters.appendChild(selectField({ label: "Hãng cần làm nổi bật", value: market.depBrand,
        onChange: v => { market.depBrand = v; draw(); }, options: brands.map(b => ({ value: b, label: L.value("manufacturer", b) })) }));
      draw();
    },

    "dac-diem"(panel, a) {
      const ATTRS = ["condition", "fuel", "type", "transmission", "drive", "cylinders", "title_status", "paint_color", "seller_type"]
        .filter(k => a["by_" + k]);
      if (!ATTRS.includes(market.attr)) market.attr = ATTRS[0];
      const filters = el("div", { class: "filters" });
      const g = el("div", { class: "grid" });
      append(panel, [filters, g]);
      const draw = () => {
        g.replaceChildren();
        const f = market.attr, all = a["by_" + f] || [];
        const known = all.filter(d => d.value !== "unknown");
        const unknown = all.find(d => d.value === "unknown");
        const total = sum(all.map(d => d.listings));
        const foot = unknown ? `Không tính ${F.int(unknown.listings)} tin rao (${F.pct(unknown.listings / total)}) không ghi ${L.field(f).toLowerCase()}.` : null;
        const byPrice = known.slice().sort((x, y) => y.median_price - x.median_price);
        const tbl = () => ({ columns: [{ label: L.field(f), render: r => L.value(f, r.value) }, { label: "Tin rao", key: "listings", fmt: F.int, align: "r" },
          { label: "Giá trung vị", key: "median_price", fmt: F.usd, align: "r" }, { label: "Giá TB", key: "avg_price", fmt: F.usd, align: "r" }], rows: all });
        C.card(g, {
          cls: "col-6", title: `Giá trung vị theo ${L.field(f).toLowerCase()}`, subtitle: "Sắp xếp từ cao đến thấp", foot,
          draw: (b, w) => C.hbar(b, w, { data: byPrice, label: d => L.value(f, d.value), value: d => d.median_price, format: F.usd,
            tip: d => [{ value: F.usd(d.median_price), label: "giá trung vị" }, { value: F.usd(d.avg_price), label: "giá trung bình" }, { value: F.int(d.listings), label: "tin rao" }] }),
          table: tbl,
        });
        const byCount = known.slice().sort((x, y) => y.listings - x.listings);
        C.card(g, {
          cls: "col-6", title: `Số tin rao theo ${L.field(f).toLowerCase()}`, subtitle: "Mức độ phổ biến trên thị trường", foot,
          draw: (b, w) => C.hbar(b, w, { data: byCount, label: d => L.value(f, d.value), value: d => d.listings,
            tip: d => [{ value: F.int(d.listings), label: "tin rao" }, { value: F.pct(d.listings / total), label: "tổng số tin" }] }),
          table: tbl,
        });
      };
      filters.appendChild(selectField({ label: "Thuộc tính", value: market.attr, onChange: v => { market.attr = v; draw(); },
        options: ATTRS.map(k => ({ value: k, label: L.field(k) })) }));
      draw();
    },

    "khu-vuc"(panel, a) {
      const st = a.by_state || [];
      const filters = el("div", { class: "filters" });
      const g = el("div", { class: "grid" });
      append(panel, [filters, g]);
      const draw = () => {
        g.replaceChildren();
        const m = METRICS[market.stateMetric];
        const values = {}; st.forEach(d => values[d.state.toLowerCase()] = d[m.key]);
        const byCode = {}; st.forEach(d => byCode[d.state.toLowerCase()] = d);
        C.card(g, {
          cls: "col-8", title: `${m.label} theo bang`, subtitle: "Mỗi ô là một bang; màu càng đậm giá trị càng lớn",
          draw: (b, w) => C.tileMap(b, w, { values, format: m.fmt, scaleLabel: m.label,
            tip: code => [{ value: F.int(byCode[code].listings), label: "tin rao" }, { value: F.usd(byCode[code].avg_price), label: "giá trung bình" },
              { value: F.int(byCode[code].avg_odometer), label: "dặm trung bình" }] }),
          table: () => ({ columns: [{ label: "Bang", render: r => L.value("state", r.state.toLowerCase()) }, { label: "Mã", key: "state" },
            { label: "Tin rao", key: "listings", fmt: F.int, align: "r" }, { label: "Giá TB", key: "avg_price", fmt: F.usd, align: "r" },
            { label: "Dặm TB", key: "avg_odometer", fmt: F.int, align: "r" }], rows: st }),
        });
        const top = st.slice().sort((x, y) => y[m.key] - x[m.key]).slice(0, 10);
        C.card(g, {
          cls: "col-4", title: `Top 10 bang · ${m.label.toLowerCase()}`,
          draw: (b, w) => C.hbar(b, w, { data: top, label: d => L.value("state", d.state.toLowerCase()), value: d => d[m.key], format: m.fmt, rowH: 28 }),
          table: () => ({ columns: [{ label: "Bang", render: r => L.value("state", r.state.toLowerCase()) },
            { label: m.label, key: m.key, fmt: m.fmt, align: "r" }], rows: top }),
        });
      };
      filters.appendChild(selectField({ label: "Chỉ số", value: market.stateMetric, onChange: v => { market.stateMetric = v; draw(); },
        options: [{ value: "listings", label: "Số tin rao" }, { value: "avg_price", label: "Giá trung bình" }] }));
      draw();
    },

    gia(panel, a) {
      const g = el("div", { class: "grid" });
      panel.appendChild(g);
      const hist = a.price_histogram || [];
      const ov = (a.overview || [])[0] || {};
      const total = sum(hist.map(d => d.listings));
      const step = hist.length > 1 ? hist[1].price_bin - hist[0].price_bin : 2500;
      C.card(g, {
        cls: "col-12", title: "Phân phối giá bán", subtitle: `Số tin rao trong mỗi khoảng giá ${F.usd(step)}`,
        draw: (b, w) => C.column(b, w, {
          data: hist, x: d => F.usdCompact(d.price_bin), y: d => d.listings, valueLabel: "tin rao", height: 280,
          tipTitle: d => `${F.usd(d.price_bin)} – ${F.usd(d.price_bin + step - 1)}`,
          tip: d => [{ value: F.int(d.listings), label: "tin rao" }, { value: F.pct(d.listings / total), label: "tổng số tin" }],
          refX: ov.median_price ? { index: (ov.median_price - hist[0].price_bin) / step - 0.5, label: "Trung vị", value: F.usd(ov.median_price) } : null,
        }),
        table: () => ({ columns: [{ label: "Khoảng giá", render: r => `${F.usd(r.price_bin)} – ${F.usd(r.price_bin + step - 1)}` },
          { label: "Tin rao", key: "listings", fmt: F.int, align: "r" }, { label: "Tỷ lệ", render: r => F.pct(r.listings / total), align: "r" }], rows: hist }),
      });
      const odo = a.by_odometer || [];
      C.card(g, {
        cls: "col-12", title: "Giá trung bình theo số dặm đã đi", subtitle: "Mỗi cột là một khoảng 20.000 dặm",
        draw: (b, w) => C.column(b, w, {
          data: odo, x: d => `${d.odometer_k}K`, y: d => d.avg_price, format: F.usd, yPrefix: "$", valueLabel: "giá trung bình",
          tipTitle: d => `${F.int(d.odometer_k * 1000)} – ${F.int(d.odometer_k * 1000 + 19999)} dặm`,
          tip: d => [{ value: F.usd(d.avg_price), label: "giá trung bình" }, { value: F.int(d.listings), label: "tin rao" }],
        }),
        table: () => ({ columns: [{ label: "Số dặm", render: r => `${F.int(r.odometer_k * 1000)} – ${F.int(r.odometer_k * 1000 + 19999)}` },
          { label: "Tin rao", key: "listings", fmt: F.int, align: "r" }, { label: "Giá TB", key: "avg_price", fmt: F.usd, align: "r" }], rows: odo }),
      });
    },
  };

  /* ---------- 3. MapReduce ---------- */
  const mr = { dim: "manufacturer", metric: "listings", top: 15, manu: "ford" };
  const ORDINAL_DIMS = ["year", "odometer_bucket", "age_bucket", "price_bucket", "cylinders"];

  async function pageMapReduce(view) {
    const d = await api("/api/mapreduce");
    const stats = d.price_stats || [], top = d.top_models || [];
    if (!stats.length) return view.appendChild(emptyBlock("Chưa có kết quả MapReduce", "Chạy bước mapreduce của pipeline.",
      "docker compose exec client bash scripts/run_pipeline.sh mapreduce"));

    view.appendChild(el("div", { class: "alert alert-info" }, icon("i-info"), el("div", null,
      el("strong", null, "Hai job MapReduce viết bằng Java, chạy trên YARN"),
      el("span", null, "PriceStatsJob: Mapper đọc dữ liệu sạch (TSV trên HDFS) → phát cặp (chiều, giá trị) kèm PriceStatsWritable (count, sum, min, max) → Combiner gộp cục bộ → 2 Reducer tính trung bình. "),
      el("span", null, "TopModelsJob: đếm số tin rao theo (hãng, dòng xe) và xếp hạng Top-N dòng xe trong từng hãng."))));

    view.appendChild(sectionTitle("PriceStatsJob · thống kê giá theo từng chiều"));
    const dims = [...new Set(stats.map(r => r.dimension))];
    if (!dims.includes(mr.dim)) mr.dim = dims[0];
    const filters = el("div", { class: "filters" });
    const g = el("div", { class: "grid" });
    append(view, [filters, g]);
    const MRM = { listings: { label: "Số tin rao", fmt: F.int }, avg_price: { label: "Giá trung bình", fmt: F.usd },
      min_price: { label: "Giá thấp nhất", fmt: F.usd }, max_price: { label: "Giá cao nhất", fmt: F.usd } };
    const draw = () => {
      g.replaceChildren();
      const m = MRM[mr.metric];
      let rows = stats.filter(r => r.dimension === mr.dim && r.value !== "unknown");
      const ordinal = ORDINAL_DIMS.includes(mr.dim);
      rows = ordinal ? rows.sort((x, y) => String(x.value).localeCompare(String(y.value), "en", { numeric: true }))
        : rows.sort((x, y) => y[mr.metric] - x[mr.metric]);
      const shown = ordinal ? rows : rows.slice(0, mr.top);
      const fv = v => mr.dim === "manufacturer_type" ? String(v).split("|").map((p, i) => L.value(i ? "type" : "manufacturer", p)).join(" · ") : L.value(mr.dim, v);
      C.card(g, {
        cls: "col-12", title: `${m.label} theo ${L.field(mr.dim).toLowerCase()}`,
        subtitle: ordinal ? `${shown.length} nhóm, theo thứ tự giá trị` : `Top ${shown.length} trên ${rows.length} giá trị`,
        draw: (b, w) => mr.dim === "year"
          ? C.column(b, w, { data: shown, x: r => String(r.value), y: r => r[mr.metric], format: m.fmt, yPrefix: mr.metric === "listings" ? "" : "$",
            tip: r => [{ value: F.int(r.listings), label: "tin rao" }, { value: F.usd(r.avg_price), label: "giá TB" }, { value: `${F.usd(r.min_price)} – ${F.usd(r.max_price)}`, label: "khoảng giá" }] })
          : C.hbar(b, w, { data: shown, label: r => fv(r.value), value: r => r[mr.metric], format: m.fmt, rowH: 28,
            tip: r => [{ value: F.int(r.listings), label: "tin rao" }, { value: F.usd(r.avg_price), label: "giá TB" }, { value: `${F.usd(r.min_price)} – ${F.usd(r.max_price)}`, label: "khoảng giá" }] }),
        table: () => ({ columns: [{ label: L.field(mr.dim), render: r => fv(r.value) }, { label: "Tin rao (count)", key: "listings", fmt: F.int, align: "r" },
          { label: "Giá TB (sum/count)", key: "avg_price", fmt: F.usd, align: "r" }, { label: "Min", key: "min_price", fmt: F.usd, align: "r" },
          { label: "Max", key: "max_price", fmt: F.usd, align: "r" }], rows }),
        foot: "Dữ liệu lấy trực tiếp từ thư mục /carsales/mr/price_stats trên HDFS (đầu ra của Reducer).",
      });
    };
    append(filters, [
      selectField({ label: "Chiều thống kê (key của Mapper)", value: mr.dim, onChange: v => { mr.dim = v; draw(); },
        options: dims.map(k => ({ value: k, label: `${L.field(k)} (${stats.filter(r => r.dimension === k).length})` })) }),
      selectField({ label: "Chỉ số", value: mr.metric, onChange: v => { mr.metric = v; draw(); },
        options: Object.entries(MRM).map(([k, m]) => ({ value: k, label: m.label })) }),
      selectField({ label: "Số dòng", value: String(mr.top), onChange: v => { mr.top = +v; draw(); },
        options: [10, 15, 30, 100].map(n => ({ value: String(n), label: `Top ${n}` })) }),
    ]);
    draw();

    if (!top.length) return;
    view.appendChild(sectionTitle("TopModelsJob · dòng xe phổ biến nhất trong từng hãng"));
    const manus = [...new Set(top.map(r => r.manufacturer))].sort((x, y) =>
      (top.find(r => r.manufacturer === y).manufacturer_total) - (top.find(r => r.manufacturer === x).manufacturer_total));
    if (!manus.includes(mr.manu)) mr.manu = manus[0];
    const f2 = el("div", { class: "filters" });
    const g2 = el("div", { class: "grid" });
    append(view, [f2, g2]);
    const draw2 = () => {
      g2.replaceChildren();
      const rows = top.filter(r => r.manufacturer === mr.manu).sort((x, y) => x.rank - y.rank);
      const total = rows.length ? rows[0].manufacturer_total : 0;
      C.card(g2, {
        cls: "col-12", title: `Top ${rows.length} dòng xe của ${L.value("manufacturer", mr.manu)}`,
        subtitle: `${F.int(total)} tin rao của hãng · nhãn hiển thị số tin rao`,
        draw: (b, w) => C.hbar(b, w, { data: rows, label: r => `${r.rank}. ${L.value("model", r.model)}`, value: r => r.listings,
          tip: r => [{ value: F.int(r.listings), label: "tin rao" }, { value: F.pct(r.listings / total), label: `tin rao của ${L.value("manufacturer", mr.manu)}` }] }),
        table: () => ({ columns: [{ label: "Hạng", key: "rank" }, { label: "Dòng xe", render: r => L.value("model", r.model) },
          { label: "Tin rao", key: "listings", fmt: F.int, align: "r" }, { label: "Tỷ lệ trong hãng", render: r => F.pct(r.listings / total), align: "r" }], rows }),
      });
    };
    f2.appendChild(selectField({ label: "Hãng xe", value: mr.manu, onChange: v => { mr.manu = v; draw2(); },
      options: manus.map(m => ({ value: m, label: `${L.value("manufacturer", m)} (${F.int(top.find(r => r.manufacturer === m).manufacturer_total)} tin)` })) }));
    draw2();
  }

  /* ---------- 4. Mô hình ---------- */
  async function pageModel(view) {
    const d = await api("/api/model");
    const met = (d.metrics || []).slice().sort((x, y) => y.r2 - x.r2);
    if (!met.length) return view.appendChild(emptyBlock("Chưa có mô hình", "Chạy bước train của pipeline.", "docker compose exec client bash scripts/run_pipeline.sh train"));
    const best = met.find(m => m.is_best) || met[0];
    met.forEach(m => m.__best = m.is_best);

    view.appendChild(el("div", { class: "kpis" },
      kpi("Mô hình được chọn", best.model, "R² cao nhất trên tập kiểm tra"),
      kpi("R² (độ phù hợp)", best.r2.toFixed(3), `giải thích ${F.pct(best.r2)} biến động giá`),
      kpi("Sai số tuyệt đối TB (MAE)", F.usd(best.mae), "lệch trung bình mỗi xe"),
      kpi("Sai số % TB (MAPE)", best.mape != null ? F.pct(best.mape > 1 ? best.mape / 100 : best.mape) : "–", "so với giá thật"),
    ));

    view.appendChild(sectionTitle("So sánh 3 thuật toán"));
    const g = el("div", { class: "grid" });
    view.appendChild(g);
    const tcard = el("section", { class: "card col-12" }, el("div", { class: "card-head" }, el("div", null,
      el("h3", { class: "card-title" }, "Kết quả trên tập kiểm tra (20% dữ liệu)"),
      el("p", { class: "card-sub" }, "Nhãn huấn luyện là log(1 + giá); các chỉ số tính trên giá gốc (USD)"))));
    C.table(tcard, {
      columns: [{ label: "Thuật toán", render: r => el("span", null, r.model, r.is_best ? [" ", badge("good", "Tốt nhất", "i-check")] : null) },
        { label: "R²", key: "r2", fmt: F.dec(3), align: "r" }, { label: "RMSE", key: "rmse", fmt: F.usd, align: "r" },
        { label: "MAE", key: "mae", fmt: F.usd, align: "r" },
        { label: "MAPE", render: r => r.mape != null ? F.pct(r.mape > 1 ? r.mape / 100 : r.mape) : "–", align: "r" },
        { label: "Thời gian huấn luyện", render: r => `${Number(r.train_seconds).toFixed(1)} giây`, align: "r" }],
      rows: met,
    });
    g.appendChild(tcard);
    const colorBest = r => r.is_best ? "var(--series-1)" : "var(--deemph)";
    C.card(g, {
      cls: "col-6", title: "R² — càng cao càng tốt", subtitle: "Mô hình tốt nhất được tô màu",
      legend: [{ label: "Mô hình được chọn", color: "var(--series-1)", type: "swatch" }, { label: "Mô hình khác", color: "var(--deemph)", type: "swatch" }],
      draw: (b, w) => C.hbar(b, w, { data: met, label: r => r.model, value: r => r.r2, max: 1, format: F.dec(3), color: colorBest, barH: 20, rowH: 40 }),
      table: () => ({ columns: [{ label: "Thuật toán", key: "model" }, { label: "R²", key: "r2", fmt: F.dec(3), align: "r" }], rows: met }),
    });
    const byMae = met.slice().sort((x, y) => x.mae - y.mae);
    C.card(g, {
      cls: "col-6", title: "MAE — càng thấp càng tốt", subtitle: "Sai số tuyệt đối trung bình (USD)",
      legend: [{ label: "Mô hình được chọn", color: "var(--series-1)", type: "swatch" }, { label: "Mô hình khác", color: "var(--deemph)", type: "swatch" }],
      draw: (b, w) => C.hbar(b, w, { data: byMae, label: r => r.model, value: r => r.mae, format: F.usd, color: colorBest, barH: 20, rowH: 40 }),
      table: () => ({ columns: [{ label: "Thuật toán", key: "model" }, { label: "MAE", key: "mae", fmt: F.usd, align: "r" }], rows: byMae }),
    });

    /* --- độ ổn định qua nhiều seed (spark/evaluate_seeds.py) --- */
    view.appendChild(sectionTitle("Độ ổn định khi chia dữ liệu theo nhiều cách"));
    const se = d.seed_eval || [];
    if (!se.length) {
      view.appendChild(emptyBlock("Chưa chạy thí nghiệm đổi seed", "Huấn luyện lại với nhiều cách chia train/test để đo độ dao động của R².",
        "docker compose exec client bash -c 'spark-submit --conf spark.yarn.archive=hdfs://master:9000/spark/spark-libs.jar spark/evaluate_seeds.py'"));
    } else {
      const seeds = [...new Set(se.map(r => r.seed))].sort((x, y) => x - y);
      const mean = v => sum(v) / v.length;
      const sd = v => v.length > 1 ? Math.sqrt(sum(v.map(x => (x - mean(v)) ** 2)) / (v.length - 1)) : 0;
      const wins = {};
      seeds.forEach(sd0 => {
        const w = se.filter(r => r.seed === sd0).sort((x, y) => y.r2 - x.r2)[0];
        wins[w.key] = (wins[w.key] || 0) + 1;
      });
      const summary = [...new Set(se.map(r => r.key))].map(k => {
        const rs = se.filter(r => r.key === k);
        const r2 = rs.map(r => r.r2), r2l = rs.map(r => r.r2_log), mae = rs.map(r => r.mae);
        return { key: k, model: rs[0].model, rs, r2m: mean(r2), r2s: sd(r2), r2min: Math.min(...r2), r2max: Math.max(...r2),
          r2lm: mean(r2l), r2ls: sd(r2l), maem: mean(mae), wins: wins[k] || 0, __best: k === best.key };
      }).sort((x, y) => y.r2m - x.r2m);
      const bs = summary.find(r => r.key === best.key) || summary[0];
      view.appendChild(el("div", { class: "alert alert-info", style: "margin-bottom:20px" }, icon("i-info"), el("div", null,
        el("strong", null, `Huấn luyện lại ${seeds.length} lần với ${seeds.length} cách chia train/test khác nhau (seed ${seeds.join(", ")})`),
        el("span", null, `Chỉ đổi cách chia dữ liệu, R² của ${bs.model} đã dao động từ ${bs.r2min.toFixed(3)} đến ${bs.r2max.toFixed(3)}. `,
          `Vì vậy nên báo cáo R² ≈ ${bs.r2m.toFixed(2)} ± ${bs.r2s.toFixed(2)} thay vì một con số duy nhất. `,
          `Trên thang log (nhãn mô hình học), R² gần như không đổi (± ${bs.r2ls.toFixed(3)}): phần dao động đến từ việc vài xe đắt rơi vào tập kiểm tra hay không.`))));
      const g3 = el("div", { class: "grid" });
      view.appendChild(g3);
      C.card(g3, {
        cls: "col-12", title: "R² của từng lần chia dữ liệu", subtitle: "Mỗi chấm là một seed · vạch đậm là trung bình · đoạn mờ là khoảng dao động",
        legend: [{ label: "Mô hình đang dùng trên web", color: "var(--series-1)" }, { label: "Mô hình khác", color: "var(--deemph)" }],
        draw: (b, w) => C.strip(b, w, { groups: summary.map(r => ({ label: r.model, emphasis: r.__best,
          points: r.rs.slice().sort((x, y) => x.seed - y.seed).map(x => ({ value: x.r2, label: `seed ${x.seed}` })) })) }),
        table: () => ({ columns: [{ label: "Seed", key: "seed" }, { label: "Thuật toán", key: "model" },
          { label: "R²", key: "r2", fmt: F.dec(4), align: "r" }, { label: "R² (log)", key: "r2_log", fmt: F.dec(4), align: "r" },
          { label: "MAE", key: "mae", fmt: F.usd, align: "r" }, { label: "RMSE", key: "rmse", fmt: F.usd, align: "r" }],
          rows: se.slice().sort((x, y) => x.seed - y.seed || y.r2 - x.r2) }),
      });
      const tc = el("section", { class: "card col-12" }, el("div", { class: "card-head" }, el("div", null,
        el("h3", { class: "card-title" }, "Tổng hợp qua các lần chạy"), el("p", { class: "card-sub" }, "Trung bình ± độ lệch chuẩn"))));
      C.table(tc, { columns: [{ label: "Thuật toán", render: r => r.model },
        { label: "R²", render: r => `${r.r2m.toFixed(3)} ± ${r.r2s.toFixed(3)}`, align: "r" },
        { label: "R² (log)", render: r => `${r.r2lm.toFixed(3)} ± ${r.r2ls.toFixed(3)}`, align: "r" },
        { label: "MAE TB", render: r => F.usd(r.maem), align: "r" },
        { label: "Tốt nhất", render: r => `${r.wins}/${seeds.length}`, align: "r" }], rows: summary });
      tc.appendChild(el("p", { class: "card-foot" }, "“Tốt nhất” = số lần thuật toán có R² cao nhất trong cùng một cách chia dữ liệu."));
      g3.appendChild(tc);
    }

    view.appendChild(sectionTitle("Mô hình dựa vào đâu để định giá?"));
    const g2 = el("div", { class: "grid" });
    view.appendChild(g2);
    const fi = (d.feature_importance || []).slice().sort((x, y) => y.importance - x.importance);
    if (fi.length) C.card(g2, {
      cls: "col-5", title: "Mức độ quan trọng của thuộc tính", subtitle: `Theo mô hình ${fi[0].model} · tổng = 100%`,
      draw: (b, w) => C.hbar(b, w, { data: fi, label: r => L.field(r.feature), value: r => r.importance, format: F.pct, rowH: 28 }),
      table: () => ({ columns: [{ label: "Thuộc tính", render: r => L.field(r.feature) }, { label: "Tầm quan trọng", key: "importance", fmt: F.pct, align: "r" }], rows: fi }),
    });
    const ps = d.predictions_sample || [];
    if (ps.length) {
      const sorted = ps.map(p => Math.max(p.price, p.pred_price)).sort((x, y) => x - y);
      const lim = sorted[Math.floor(sorted.length * 0.98)];
      C.card(g2, {
        cls: "col-7", title: "Giá thật và giá dự đoán", subtitle: `${F.int(ps.length)} xe ngẫu nhiên trong tập kiểm tra · điểm càng gần đường chéo càng chính xác`,
        draw: (b, w) => C.scatter(b, w, { points: ps.map(p => ({ x: p.price, y: p.pred_price, p })), limit: lim, height: 340,
          xLabel: "Giá thật (USD)", yLabel: "Giá dự đoán (USD)", tipTitle: q => `${L.value("manufacturer", q.p.manufacturer)} · đời ${q.p.year} · ${F.int(q.p.odometer)} dặm` }),
        table: () => ({ columns: [{ label: "Hãng", render: r => L.value("manufacturer", r.manufacturer) }, { label: "Năm", key: "year" },
          { label: "Số dặm", key: "odometer", fmt: F.int, align: "r" }, { label: "Giá thật", key: "price", fmt: F.usd, align: "r" },
          { label: "Dự đoán", key: "pred_price", fmt: F.usd, align: "r" }], rows: ps.slice(0, 200) }),
      });
    }
  }

  /* ---------- 5. Định giá xe ---------- */
  const pred = { form: null, result: null, history: [], dirty: false };
  const FORM_SECTIONS = [
    ["Thông tin xe", ["manufacturer", "model", "year", "odometer", "type", "cylinders_cat", "fuel", "transmission", "drive"]],
    ["Tình trạng & giấy tờ", ["condition", "title_status", "paint_color"]],
    ["Giao dịch", ["state", "seller_type"]],
  ];
  const ODO_MAX = 400000;

  async function pagePredict(view) {
    const o = await api("/api/options");
    const opts = o.options, models = o.models;
    const pick = col => {
      const list = opts[col] || [];
      const k = list.find(x => x.value !== "unknown" && x.value !== "other");
      return (k || list[0] || {}).value;
    };
    const fresh = !pred.form;
    if (!pred.form) {
      const manu = (opts.manufacturer || []).some(x => x.value === "ford") ? "ford" : pick("manufacturer");
      pred.form = { manufacturer: manu, model: ((models[manu] || [])[0] || { value: "other" }).value, year: Math.min(2018, o.year_max), odometer: 60000 };
      FORM_SECTIONS.flatMap(s => s[1]).forEach(c => { if (!(c in pred.form) && opts[c]) pred.form[c] = pick(c); });
      if (!opts.seller_type) pred.form.seller_type = "unknown";
    }
    const F0 = pred.form;
    const g = el("div", { class: "grid" });
    view.appendChild(g);

    /* --- form --- */
    const form = el("form", { class: "card col-5", novalidate: true, "aria-labelledby": "pf-title" },
      el("div", { class: "card-head" }, el("div", null, el("h2", { class: "card-title", id: "pf-title" }, "Thông tin chiếc xe"),
        el("p", { class: "card-sub" }, "Các trường đều bắt buộc. Giá trị mặc định là lựa chọn phổ biến nhất."))));
    const controls = {};
    const optionList = col => (opts[col] || []).map(x => ({ value: x.value, label: L.value(col, x.value) }));
    const modelOptions = manu => [...(models[manu] || []).map(x => ({ value: x.value, label: `${L.value("model", x.value)} (${F.int(x.listings)} tin)` })),
      { value: "other", label: "Dòng khác / không có trong danh sách" }];

    function fieldFor(col) {
      const id = "pf-" + col;
      if (col === "year" || col === "odometer") {
        const isYear = col === "year";
        const input = el("input", { class: "input", id, type: "number", inputmode: "numeric", required: true,
          min: isYear ? o.year_min : 0, max: isYear ? o.year_max : ODO_MAX, step: isYear ? 1 : 1000, value: F0[col],
          "aria-describedby": `${id}-hint ${id}-err` });
        const err = el("span", { class: "error-msg", id: id + "-err", role: "alert" });
        controls[col] = { input, err, validate: () => validateNum(col, input, err) };
        input.addEventListener("blur", () => controls[col].validate());
        input.addEventListener("input", () => { if (input.getAttribute("aria-invalid") === "true") controls[col].validate(); onDirty(); });
        return el("div", { class: "field" }, el("label", { for: id }, L.field(col)),
          isYear ? input : el("div", { class: "input-group" }, input, el("span", { class: "input-addon" }, "dặm")),
          el("span", { class: "hint", id: id + "-hint" }, isYear ? `Từ ${o.year_min} đến ${o.year_max}` : `Từ 0 đến ${F.int(ODO_MAX)} dặm (1 dặm ≈ 1,6 km)`), err);
      }
      if (col === "seller_type" && !opts.seller_type) return null;
      const list = col === "model" ? modelOptions(F0.manufacturer)
        : col === "manufacturer" ? (opts.manufacturer || []).map(x => ({ value: x.value, label: `${L.value("manufacturer", x.value)} (${F.int(x.listings)} tin)` }))
          : optionList(col);
      const wrap = selectField({ id, label: L.field(col), options: list, value: F0[col], required: true,
        hint: col === "model" ? "Danh sách thay đổi theo hãng đã chọn" : col === "manufacturer" ? "Số trong ngoặc là số tin rao trong dữ liệu" : null,
        onChange: v => {
          F0[col] = v;
          if (col === "manufacturer") {
            const sel = controls.model.input;
            sel.replaceChildren(...modelOptions(v).map(x => el("option", { value: x.value }, x.label)));
            sel.value = F0.model = modelOptions(v)[0].value;
          }
          if (col === "manufacturer" || col === "model") applyProfile(false);
          onDirty();
        } });
      controls[col] = { input: wrap.querySelector("select") };
      return wrap;
    }
    function validateNum(col, input, err) {
      const raw = input.value.trim(), v = Number(raw);
      let msg = "";
      if (raw === "") msg = `Vui lòng nhập ${L.field(col).toLowerCase()}.`;
      else if (!Number.isFinite(v)) msg = "Giá trị phải là số.";
      else if (col === "year" && (v < o.year_min || v > o.year_max || !Number.isInteger(v))) msg = `Năm sản xuất phải là số nguyên từ ${o.year_min} đến ${o.year_max}.`;
      else if (col === "odometer" && (v < 0 || v > ODO_MAX)) msg = `Số dặm phải trong khoảng 0 – ${F.int(ODO_MAX)}.`;
      err.textContent = msg;
      input.setAttribute("aria-invalid", msg ? "true" : "false");
      if (!msg) F0[col] = v;
      return !msg;
    }
    const profileNote = el("p", { class: "hint profile-note", role: "status" });
    FORM_SECTIONS.forEach(([title, cols], i) => {
      const fs = el("fieldset", { class: "form-section" }, el("legend", null, title));
      if (i === 0) fs.appendChild(profileNote);
      fs.appendChild(el("div", { class: "form-grid" }, cols.map(fieldFor)));
      form.appendChild(fs);
    });
    /* Tự điền thông số kỹ thuật phổ biến nhất của dòng xe (tránh cấu hình vô lý như F-150 4 xi-lanh) */
    const SPEC = ["type", "cylinders_cat", "fuel", "transmission", "drive"];
    let profileReq = 0;
    async function applyProfile(initial) {
      const req = ++profileReq, manu = F0.manufacturer, model = F0.model;
      let p;
      try { p = await api(`/api/profile?manufacturer=${encodeURIComponent(manu)}&model=${encodeURIComponent(model)}`); }
      catch (e) { profileNote.textContent = ""; return; }
      if (req !== profileReq) return;
      const changed = [];
      SPEC.forEach(c => {
        if (!p[c] || !controls[c] || ![...controls[c].input.options].some(o => o.value === p[c])) return;
        if (F0[c] !== p[c]) changed.push(L.field(c).toLowerCase());
        F0[c] = controls[c].input.value = p[c];
      });
      if (initial) {
        F0.year = controls.year.input.value = Math.min(Math.max(p.year, o.year_min), o.year_max);
        F0.odometer = controls.odometer.input.value = p.odometer;
      }
      const who = carName(manu, model);
      profileNote.replaceChildren(icon("i-info"), ` Đã điền sẵn thông số phổ biến nhất của ${who} (${F.int(p.count)} tin rao). Bạn có thể sửa lại.`);
    }
    if (fresh) applyProfile(true);
    const submit = el("button", { class: "btn btn-primary btn-lg", type: "submit" }, icon("i-tag"), el("span", null, "Định giá xe"));
    const resetBtn = el("button", { class: "btn btn-secondary", type: "button", onclick: () => { pred.form = null; pred.dirty = false; render(); } }, "Đặt lại");
    form.appendChild(el("div", { class: "form-actions" }, submit, resetBtn));

    /* --- kết quả --- */
    const resultCard = el("section", { class: "card", "aria-labelledby": "pr-title", "aria-live": "polite" });
    const resultCol = el("div", { class: "col-7 stack" }, resultCard);
    append(g, [form, resultCol]);
    const historyHost = el("div");
    resultCol.appendChild(historyHost);

    function onDirty() {
      if (!pred.result || pred.dirty) return;
      pred.dirty = true;
      showResult();
    }
    function showResult(state, errMsg) {
      resultCard.replaceChildren(el("div", { class: "card-head" }, el("div", null, el("h2", { class: "card-title", id: "pr-title" }, "Kết quả định giá"))));
      if (state === "loading") {
        resultCard.appendChild(el("div", { class: "result-empty", role: "status" }, spinner(), el("strong", null, "Đang chạy mô hình Spark MLlib…"), "Thường mất 1–3 giây"));
        return;
      }
      if (state === "error") {
        resultCard.appendChild(errorBlock(errMsg, () => form.requestSubmit()));
        return;
      }
      const r = pred.result;
      if (!r) {
        resultCard.appendChild(el("div", { class: "result-empty" }, icon("i-tag"), el("strong", null, "Chưa có kết quả"),
          "Điền thông tin xe ở bên trái rồi bấm “Định giá xe”.", el("span", { class: "kpi-note" }, "Hệ thống cũng so sánh với các tin rao tương tự trong dữ liệu thật.")));
        return;
      }
      const body = el("div", { class: pred.dirty ? "is-stale" : null });
      if (pred.dirty) resultCard.appendChild(el("div", { class: "alert alert-info", style: "margin-bottom:16px" }, icon("i-info"),
        el("span", null, "Thông tin xe đã thay đổi — bấm “Định giá xe” để cập nhật kết quả.")));
      resultCard.appendChild(body);
      const inp = r.input;
      append(body, [
        el("div", { class: "hero-label" }, `Giá bán dự đoán cho ${carName(inp.manufacturer, inp.model)} đời ${inp.year}, ${F.int(inp.odometer)} dặm`),
        el("div", { class: "result-price num" }, F.usd(r.price)),
        r.low != null ? el("div", { class: "result-range" }, `Khoảng hợp lý: ${F.usd(r.low)} – ${F.usd(r.high)} (± sai số trung bình MAE ${F.usd(r.mae)})`) : null,
        el("div", { class: "result-meta" },
          r.model_name ? badge("accent", `Mô hình: ${r.model_name}`, "i-brain") : null,
          r.model_used === "other" ? badge("warning", "Dòng xe ít dữ liệu: mô hình dùng nhóm “Dòng xe khác”", "i-alert") : badge("good", "Dòng xe có trong dữ liệu huấn luyện", "i-check")),
      ]);
      // đường giá theo số dặm
      const curveHost = el("div", { class: "viz", style: "margin-top:24px" });
      append(body, [el("h3", { class: "card-title", style: "margin-top:24px" }, "Giá dự đoán thay đổi thế nào theo số dặm?"),
        el("p", { class: "card-sub" }, "Giữ nguyên các thông tin khác, chỉ thay đổi số dặm đã đi. Mô hình cây (GBT/RF) chia dữ liệu theo từng ngưỡng nên đường có thể gấp khúc."), curveHost]);
      autoDraw(curveHost, (hst, w) => C.line(hst, w, {
        series: [{ name: "Giá dự đoán", points: r.curve.map(p => ({ x: p.odometer, y: p.price })) }],
        format: F.usd, yPrefix: "$", xFormat: v => F.compact(v), tipTitle: v => `${F.int(v)} dặm`, height: 220,
        marker: { x: inp.odometer, y: r.price, label: "Xe của bạn" }, ariaLabel: "Giá dự đoán theo số dặm",
      }));
      // so sánh thị trường
      const s = r.similar;
      body.appendChild(el("h3", { class: "card-title", style: "margin-top:24px" }, "So với tin rao tương tự"));
      if (!s) {
        body.appendChild(el("p", { class: "card-sub" }, "Không có tin rao cùng hãng/dòng xe đời ±1 năm trong dữ liệu để so sánh."));
      } else {
        body.appendChild(el("p", { class: "card-sub" },
          `${F.int(s.count)} tin rao ${carName(inp.manufacturer, r.model_used === "other" ? null : inp.model)} đời ${inp.year - 1}–${inp.year + 1}; vạch xanh là khoảng giá của 50% tin rao ở giữa.`));
        if (s.count >= 4) {
          const rf = el("div", { class: "viz range-figure" });
          body.appendChild(rf);
          autoDraw(rf, (hst, w) => C.rangeFigure(hst, w, { value: r.price, p25: s.p25, p75: s.p75, median: s.median }));
        }
        const pos = r.price < s.p25 ? ["warning", "Thấp hơn phần lớn xe tương tự"] : r.price > s.p75 ? ["warning", "Cao hơn phần lớn xe tương tự"] : ["good", "Nằm trong khoảng giá phổ biến"];
        body.appendChild(el("div", { class: "result-meta" }, badge(pos[0], pos[1], pos[0] === "good" ? "i-check" : "i-alert")));
        body.appendChild(el("p", { class: "card-sub", style: "margin:16px 0 8px" }, "6 tin rao có số dặm gần nhất với xe của bạn"));
        C.table(body, { columns: [{ label: "Dòng xe", render: x => carName(x.manufacturer, x.model) }, { label: "Năm", key: "year" },
          { label: "Số dặm", key: "odometer", fmt: F.int, align: "r" }, { label: "Bang", render: x => String(x.state).toUpperCase() },
          { label: "Người bán", render: x => L.value("seller_type", x.seller_type) }, { label: "Giá rao", key: "price", fmt: F.usd, align: "r" }], rows: s.examples || [] });
      }
    }
    function showHistory() {
      historyHost.replaceChildren();
      if (pred.history.length < 2) return;
      const c = el("section", { class: "card" }, el("div", { class: "card-head" }, el("div", null,
        el("h3", { class: "card-title" }, "Lịch sử định giá trong phiên"), el("p", { class: "card-sub" }, "Giúp so sánh nhanh các cấu hình khác nhau"))));
      C.table(c, { columns: [{ label: "Lúc", key: "time" }, { label: "Xe", render: x => carName(x.input.manufacturer, x.input.model) },
        { label: "Năm", render: x => x.input.year }, { label: "Số dặm", render: x => F.int(x.input.odometer), align: "r" },
        { label: "Tình trạng", render: x => L.value("condition", x.input.condition) }, { label: "Giá dự đoán", render: x => F.usd(x.price), align: "r" }],
        rows: pred.history });
      historyHost.appendChild(c);
    }

    form.addEventListener("submit", async e => {
      e.preventDefault();
      const bad = ["year", "odometer"].filter(c => !controls[c].validate());
      if (bad.length) { controls[bad[0]].input.focus(); return; }
      FORM_SECTIONS.flatMap(s => s[1]).forEach(c => { if (controls[c] && controls[c].input.tagName === "SELECT") F0[c] = controls[c].input.value; });
      submit.disabled = true; submit.setAttribute("aria-busy", "true");
      submit.replaceChildren(spinner(), el("span", null, "Đang định giá…"));
      showResult("loading");
      try {
        const body = Object.assign({}, F0, { year: Number(F0.year), odometer: Number(F0.odometer) });
        const r = await api("/api/predict", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) });
        r.input = body;
        pred.result = r; pred.dirty = false;
        pred.history.unshift({ time: new Date().toLocaleTimeString("vi-VN", { hour: "2-digit", minute: "2-digit", second: "2-digit" }), input: body, price: r.price });
        pred.history = pred.history.slice(0, 8);
        showResult(); showHistory();
        if (window.matchMedia("(max-width: 900px)").matches) resultCard.scrollIntoView({ behavior: "smooth", block: "start" });
      } catch (err) {
        showResult("error", err.message);
      } finally {
        submit.disabled = false; submit.removeAttribute("aria-busy");
        submit.replaceChildren(icon("i-tag"), el("span", null, "Định giá xe"));
      }
    });
    showResult(); showHistory();
  }

  /* ---------- 6. Cụm Hadoop ---------- */
  let clusterTimer = null;
  async function pageCluster(view) {
    const top = el("div", { class: "filters", style: "justify-content:space-between" });
    const body = el("div");
    append(view, [top, body]);
    const stamp = el("span", { class: "kpi-note", role: "status" });
    const refreshBtn = el("button", { class: "btn btn-secondary btn-sm", type: "button", onclick: () => load(true) }, icon("i-refresh"), "Làm mới");
    append(top, [el("div", { class: "card-sub" }, "Số liệu lấy trực tiếp từ REST API của NameNode (JMX, WebHDFS) và ResourceManager. Tự làm mới mỗi 15 giây."),
      el("div", { style: "display:flex;gap:12px;align-items:center" }, stamp, refreshBtn)]);
    body.appendChild(loadingBlock("Đang hỏi NameNode và ResourceManager…"));
    const token = routeToken;
    async function load(manual) {
      clearTimeout(clusterTimer);
      let d;
      try {
        d = await api("/api/cluster", { cache: "no-store" });
      } catch (e) {
        body.replaceChildren(errorBlock(e.message, () => load(true)));
        return;
      }
      if (token !== routeToken) return;
      drawCluster(body, d);
      stamp.textContent = "Cập nhật lúc " + new Date().toLocaleTimeString("vi-VN");
      if (manual) toast("Đã cập nhật trạng thái cụm.", "ok");
      clusterTimer = setTimeout(() => { if (token === routeToken) load(false); }, 15000);
    }
    await load(false);
  }

  function drawCluster(body, d) {
    body.replaceChildren();
    const nn = d.namenode, y = d.yarn;
    if (!nn && !y) {
      body.appendChild(errorBlock("Không kết nối được NameNode (master:9870) và ResourceManager (master:8088). Kiểm tra container master.", null));
      return;
    }
    const live = nn ? nn.NumLiveDataNodes : 0, dead = nn ? nn.NumDeadDataNodes : 0;
    const okHdfs = nn && dead === 0 && live > 0 && nn.Safemode === "OFF";
    const okYarn = y && y.activeNodes > 0 && !y.unhealthyNodes && !y.lostNodes;
    const used = nn ? nn.CapacityUsed : 0, cap = nn ? nn.CapacityTotal : 0;
    append(body, [
      el("div", { class: "result-meta", style: "margin:0 0 16px" },
        okHdfs ? badge("good", "HDFS hoạt động bình thường", "i-check") : badge("critical", "HDFS có sự cố", "i-alert"),
        okYarn ? badge("good", "YARN hoạt động bình thường", "i-check") : badge("critical", "YARN có sự cố", "i-alert"),
        nn && nn.Version ? badge("accent", `Hadoop ${nn.Version}`) : null),
      el("div", { class: "kpis" },
        kpi("DataNode đang sống", nn ? `${live} / ${live + dead}` : "–", dead ? `${dead} node ngừng hoạt động` : "Không có node chết"),
        kpi("NodeManager", y ? `${y.activeNodes} / ${y.totalNodes}` : "–", y ? `${F.int(y.totalMB)} MB · ${y.totalVirtualCores} vCore` : ""),
        kpi("Dung lượng HDFS đã dùng", bytes(used), cap ? `${F.pct(used / cap)} của ${bytes(cap)}` : ""),
        kpi("Block / tệp", nn ? `${F.int(nn.BlocksTotal)} / ${F.int(nn.FilesTotal)}` : "–", nn ? (nn.UnderReplicatedBlocks ? `${nn.UnderReplicatedBlocks} block thiếu bản sao` : "Mọi block đủ 2 bản sao") : ""),
        kpi("Ứng dụng YARN", y ? F.int(y.appsCompleted + y.appsRunning + y.appsFailed + y.appsKilled) : "–",
          y ? `${y.appsRunning} đang chạy · ${y.appsFailed} lỗi · ${y.appsKilled} bị hủy` : "")),
    ]);

    const g = el("div", { class: "grid", style: "margin-top:20px" });
    body.appendChild(g);
    const card = (cls, title, sub, content) => el("section", { class: "card " + cls },
      el("div", { class: "card-head" }, el("div", null, el("h3", { class: "card-title" }, title), sub ? el("p", { class: "card-sub" }, sub) : null)), content);

    const dn = el("div");
    C.table(dn, { columns: [{ label: "DataNode", key: "name" }, { label: "Trạng thái", render: r => statusBadge(r.state) },
      { label: "Đã dùng", render: r => bytes(r.used), align: "r" }, { label: "Block", key: "blocks", fmt: F.int, align: "r" },
      { label: "Liên lạc gần nhất", render: r => `${r.last_contact} giây trước`, align: "r" }], rows: d.datanodes });
    g.appendChild(card("col-6", "HDFS · DataNode", "Lưu các block dữ liệu, mỗi block có 2 bản sao", dn));
    const nm = el("div");
    C.table(nm, { columns: [{ label: "NodeManager", key: "nodeHostName" }, { label: "Trạng thái", render: r => statusBadge(r.state, true) },
      { label: "Container", key: "numContainers", align: "r" },
      { label: "Bộ nhớ dùng", render: r => `${F.int(r.usedMemoryMB)} / ${F.int(r.usedMemoryMB + r.availMemoryMB)} MB`, align: "r" },
      { label: "vCore dùng", render: r => `${r.usedVirtualCores} / ${r.usedVirtualCores + r.availableVirtualCores}`, align: "r" }], rows: d.nodemanagers });
    g.appendChild(card("col-6", "YARN · NodeManager", "Cấp container cho task MapReduce và executor Spark", nm));

    const dirs = el("div");
    C.table(dirs, { columns: [{ label: "Dữ liệu", key: "label" }, { label: "Đường dẫn HDFS", render: r => el("code", null, r.path) },
      { label: "Số tệp", key: "files", fmt: F.int, align: "r" }, { label: "Kích thước", render: r => bytes(r.length), align: "r" },
      { label: "Chiếm dụng (×bản sao)", render: r => bytes(r.consumed), align: "r" }], rows: d.hdfs_dirs });
    g.appendChild(card("col-12", "Dữ liệu của dự án trên HDFS", "Kích thước thực chiếm dụng gấp đôi do replication = 2", dirs));

    const apps = el("div");
    if (d.apps.length) C.table(apps, { columns: [{ label: "Ứng dụng", render: r => el("span", { class: "trunc", title: r.name }, r.name) }, { label: "Loại", key: "applicationType" },
      { label: "Trạng thái", render: r => statusBadge(r.state === "FINISHED" ? r.finalStatus : r.state) },
      { label: "Bắt đầu", render: r => dateTime(r.startedTime) }, { label: "Thời gian chạy", render: r => duration(r.elapsedTime), align: "r" }], rows: d.apps });
    else apps.appendChild(el("div", { class: "empty" }, icon("i-clock"), el("strong", null, "Chưa có ứng dụng nào"), "Chạy pipeline để thấy các job MapReduce và Spark."));
    g.appendChild(card("col-12", "Ứng dụng gần đây trên YARN", "20 job MapReduce / Spark mới nhất", apps));

    const links = [["HDFS NameNode", "http://localhost:9870", "Duyệt tệp, xem block và DataNode"],
      ["YARN ResourceManager", "http://localhost:8088", "Theo dõi job, container, hàng đợi"],
      ["MapReduce JobHistory", "http://localhost:19888", "Counter, log của job đã chạy"]];
    g.appendChild(card("col-12", "Giao diện quản trị gốc của Hadoop", "Mở trong tab mới",
      el("div", { class: "kpis" }, links.map(([t, u, s]) => el("a", { class: "kpi link-tile", href: u, target: "_blank", rel: "noopener" },
        el("div", { class: "kpi-label" }, t), el("div", { style: "font-weight:600;display:flex;align-items:center;gap:6px" }, u.replace("http://", ""), icon("i-external")),
        el("div", { class: "kpi-note" }, s))))));
  }

  /* ============================================================ ROUTER */
  const ROUTES = {
    "tong-quan": { group: "Phân tích", title: "Tổng quan", needsData: true, render: pageOverview,
      desc: "Bức tranh chung về thị trường xe cũ tại Mỹ từ dữ liệu Craigslist, được xử lý trên cụm Hadoop." },
    "thi-truong": { group: "Phân tích", title: "Thị trường xe", needsData: true, render: pageMarket,
      desc: "Kết quả Spark SQL: giá và số lượng tin rao theo hãng, đời xe, đặc điểm, khu vực." },
    "mapreduce": { group: "Phân tích", title: "Kết quả MapReduce", needsData: true, render: pageMapReduce,
      desc: "Đầu ra của các job MapReduce viết bằng Java, đọc trực tiếp từ HDFS." },
    "du-doan": { group: "Dự đoán", title: "Định giá xe", needsData: true, render: pagePredict,
      desc: "Nhập thông tin chiếc xe để mô hình Spark MLlib ước tính giá bán hợp lý." },
    "mo-hinh": { group: "Dự đoán", title: "Mô hình học máy", needsData: true, render: pageModel,
      desc: "So sánh Linear Regression, Random Forest và Gradient-Boosted Trees trên cùng tập kiểm tra." },
    "cum-hadoop": { group: "Hệ thống", title: "Cụm Hadoop", needsData: false, render: pageCluster,
      desc: "Trạng thái HDFS và YARN theo thời gian thực." },
  };
  let current = null, routeToken = 0, firstRender = true;

  async function render() {
    const key = (location.hash.replace(/^#\/?/, "").split(/[/?]/)[0]) || "tong-quan";
    const route = ROUTES[key];
    if (!route) { location.replace("#/tong-quan"); return; }
    const changed = current !== route;
    current = route;
    const token = ++routeToken;
    clearTimeout(clusterTimer);
    C.hideTip();
    document.querySelectorAll(".sidebar nav a").forEach(a => {
      if (a.dataset.route === key) a.setAttribute("aria-current", "page"); else a.removeAttribute("aria-current");
    });
    $("#crumb-group").textContent = route.group;
    $("#crumb-page").textContent = route.title;
    $("#page-title").textContent = route.title;
    $("#page-desc").textContent = route.desc;
    document.title = `${route.title} · Car Price Insight`;
    closeDrawer();

    const view = $("#view");
    const gate = route.needsData ? stateGate() : null;
    if (gate) { view.replaceChildren(gate); return; }
    view.replaceChildren(loadingBlock());
    const frag = el("div", { class: "page" });
    try {
      await route.render(frag);
      if (token !== routeToken) return;
      view.replaceChildren(frag);
    } catch (e) {
      if (token !== routeToken) return;
      if (e.status === 503) { pollHealth(); view.replaceChildren(stateGate() || errorBlock(e.message, render)); }
      else view.replaceChildren(errorBlock(e.message, render));
    }
    if (changed && !firstRender) $("#main").focus({ preventScroll: true });
    if (changed) window.scrollTo(0, 0);
    firstRender = false;
  }
  // Trang Cụm Hadoop và trang Định giá phải vẽ vào DOM thật ngay (tự cập nhật / ResizeObserver)
  ["cum-hadoop"].forEach(k => {
    const orig = ROUTES[k].render;
    ROUTES[k].render = async frag => { $("#view").replaceChildren(frag); await orig(frag); };
  });

  /* ------------------------------------------------------- khung ứng dụng */
  function openDrawer() {
    $("#sidebar").classList.add("open"); $("#scrim").hidden = false;
    $("#menu-btn").setAttribute("aria-expanded", "true");
    const first = $("#sidebar nav a"); if (first) first.focus();
  }
  function closeDrawer() {
    if (!$("#sidebar").classList.contains("open")) return;
    $("#sidebar").classList.remove("open"); $("#scrim").hidden = true;
    $("#menu-btn").setAttribute("aria-expanded", "false");
  }
  $("#menu-btn").addEventListener("click", () => $("#sidebar").classList.contains("open") ? closeDrawer() : openDrawer());
  $("#scrim").addEventListener("click", closeDrawer);
  document.addEventListener("keydown", e => {
    if (e.key !== "Escape") return;
    C.hideTip();
    if ($("#sidebar").classList.contains("open")) { closeDrawer(); $("#menu-btn").focus(); }
  });

  function setThemeLabel() {
    $("#theme-btn").setAttribute("aria-label", C.isDark() ? "Chuyển sang giao diện sáng" : "Chuyển sang giao diện tối");
    $("#theme-btn").title = C.isDark() ? "Giao diện sáng" : "Giao diện tối";
  }
  $("#theme-btn").addEventListener("click", () => {
    const next = C.isDark() ? "light" : "dark";
    document.documentElement.setAttribute("data-theme", next);
    localStorage.setItem("theme", next);
    setThemeLabel();
    render();   // biểu đồ dùng bậc màu riêng cho từng chế độ
  });
  matchMedia("(prefers-color-scheme: dark)").addEventListener("change", () => {
    if (!localStorage.getItem("theme")) { setThemeLabel(); render(); }
  });
  $("#reload-btn").addEventListener("click", reloadData);
  window.addEventListener("hashchange", render);

  setThemeLabel();
  (async () => {
    health = { status: undefined };
    await pollHealth();
    render();
  })();
})();
