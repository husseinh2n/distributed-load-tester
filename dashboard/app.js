/* ─────────────────────────────────────────────────────────────────────────
 * LoadForge Dashboard — Zero-Build Single Page App
 * Dual mode:
 *   • Live Mode: connects to FastAPI Orchestrator (/api/v1/*, /readyz)
 *   • Demo Mode: simulates Redis Streams queue, worker fleet & K8s autoscaler
 *                client-side (auto-enabled on GitHub Pages or when offline)
 * ───────────────────────────────────────────────────────────────────────── */

(() => {
  "use strict";

  const PRESETS = {
    fast: {
      name: "Fast API Burst",
      target_url: "https://httpbin.org/get",
      method: "GET",
      total_requests: 5000,
      concurrency: 120,
      timeout_seconds: 10,
      profile: { baseRps: 920, p50: 19, p95: 44, p99: 86, errorRate: 0.008, errorTypes: ["timeout"] },
    },
    stress: {
      name: "High-Concurrency Stress",
      target_url: "https://api.example.com/checkout",
      method: "POST",
      total_requests: 20000,
      concurrency: 400,
      timeout_seconds: 15,
      profile: { baseRps: 1450, p50: 68, p95: 195, p99: 420, errorRate: 0.032, errorTypes: ["timeout", "connection_error"] },
    },
    flaky: {
      name: "Flaky Endpoint Chaos",
      target_url: "http://demo-target:8080/flaky?error_rate=0.15",
      method: "GET",
      total_requests: 3000,
      concurrency: 80,
      timeout_seconds: 5,
      profile: { baseRps: 540, p50: 42, p95: 165, p99: 390, errorRate: 0.145, errorTypes: ["http_5xx", "timeout", "connection_error"] },
    },
    local: {
      name: "Local Demo Target (/fast)",
      target_url: "http://demo-target:8080/fast",
      method: "GET",
      total_requests: 4000,
      concurrency: 100,
      timeout_seconds: 10,
      profile: { baseRps: 1280, p50: 11, p95: 27, p99: 52, errorRate: 0.002, errorTypes: ["timeout"] },
    },
  };

  const MAX_PODS = 10;
  const MIN_PODS = 2;
  const TASKS_PER_WORKER = 2;
  const COOLDOWN_TICKS = 6; // 6 * 500ms = 3s simulated cooldown (real K8s default is 60s)

  const state = {
    mode: "demo", // "demo" | "live"
    apiBase: sessionStorage.getItem("loadforge_api_base") || "",
    apiKey: sessionStorage.getItem("loadforge_api_key") || "",
    filter: "ALL",
    selectedTestId: null,
    tests: [],
    results: new Map(), // test_id -> TestResultSummary
    seriesByTest: new Map(), // test_id -> { labels, rps, p50, p95, p99 }
    stats: {
      total_tests: 0,
      running_tests: 0,
      queue_depth: 0,
    },
    workerFleet: {
      currentReplicas: MIN_PODS,
      desiredReplicas: MIN_PODS,
      busyCount: 0,
      cooldownRemaining: 0,
      labels: [],
      replicasHistory: [],
      queueHistory: [],
      events: [],
    },
    livePollTimer: null,
    simTimer: null,
    activeSim: null,
    charts: {
      telemetry: null,
      autoscaler: null,
      distribution: null,
    },
  };

  // ── DOM Helpers ──────────────────────────────────────────────────────────
  const $ = (id) => document.getElementById(id);

  function escapeHtml(str) {
    return String(str ?? "")
      .replaceAll("&", "&amp;")
      .replaceAll("<", "&lt;")
      .replaceAll(">", "&gt;")
      .replaceAll('"', "&quot;")
      .replaceAll("'", "&#39;");
  }

  function formatNumber(n) {
    return Number(n || 0).toLocaleString();
  }

  function formatBytes(bytes) {
    if (!bytes || bytes <= 0) return "0 B";
    const units = ["B", "KB", "MB", "GB"];
    let idx = 0;
    let val = bytes;
    while (val >= 1024 && idx < units.length - 1) {
      val /= 1024;
      idx += 1;
    }
    return `${val.toFixed(val >= 100 || idx === 0 ? 0 : 1)} ${units[idx]}`;
  }

  function formatTime(iso) {
    if (!iso) return "—";
    const d = new Date(iso);
    if (Number.isNaN(d.getTime())) return "—";
    return d.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" });
  }

  function shortStamp() {
    return new Date().toLocaleTimeString([], { hour12: false, minute: "2-digit", second: "2-digit" });
  }

  function uuidLike() {
    if (crypto && typeof crypto.randomUUID === "function") return crypto.randomUUID();
    return "xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx".replace(/[xy]/g, (c) => {
      const r = (Math.random() * 16) | 0;
      const v = c === "x" ? r : (r & 0x3) | 0x8;
      return v.toString(16);
    });
  }

  function getApiUrl(path) {
    const base = state.apiBase.trim().replace(/\/+$/, "");
    return `${base}${path}`;
  }

  function getHeaders(includeJson = false) {
    const h = {};
    if (includeJson) h["Content-Type"] = "application/json";
    if (state.apiKey.trim()) h["X-API-Key"] = state.apiKey.trim();
    return h;
  }

  // ── Demo Data Seeding ────────────────────────────────────────────────────
  function buildHistoricalSeries(profile, points = 16) {
    const labels = [];
    const rps = [];
    const p50 = [];
    const p95 = [];
    const p99 = [];
    const now = Date.now();

    for (let i = points - 1; i >= 0; i -= 1) {
      const t = new Date(now - i * 1500);
      labels.push(t.toLocaleTimeString([], { hour12: false, minute: "2-digit", second: "2-digit" }));
      const ramp = i > points - 4 ? (points - i) / 4 : i < 2 ? (i + 1) / 3 : 1;
      const jitter = 0.88 + Math.random() * 0.24;
      rps.push(Math.round(profile.baseRps * ramp * jitter));
      p50.push(+(profile.p50 * (0.9 + Math.random() * 0.22)).toFixed(1));
      p95.push(+(profile.p95 * (0.88 + Math.random() * 0.26)).toFixed(1));
      p99.push(+(profile.p99 * (0.85 + Math.random() * 0.32)).toFixed(1));
    }
    return { labels, rps, p50, p95, p99 };
  }

  function seedDemoData() {
    const now = Date.now();
    const seeds = [
      {
        id: uuidLike(),
        name: "Checkout API Peak Benchmark",
        target_url: "https://api.example.com/v2/checkout",
        method: "POST",
        total_requests: 15000,
        concurrency: 250,
        timeout_seconds: 15,
        status: "COMPLETED",
        created_at: new Date(now - 1000 * 60 * 18).toISOString(),
        profile: { baseRps: 1380, p50: 44, p95: 122, p99: 268, errorRate: 0.014, errorTypes: ["timeout", "connection_error"] },
        result: {
          total_requests_sent: 15000,
          successful_requests: 14790,
          failed_requests: 210,
          avg_latency_ms: 56.4,
          p50_latency_ms: 44.2,
          p95_latency_ms: 121.8,
          p99_latency_ms: 268.5,
          requests_per_second: 1362.4,
          total_bytes_received: 24_820_510,
          error_distribution: { timeout: 142, connection_error: 68 },
          started_at: new Date(now - 1000 * 60 * 18).toISOString(),
          completed_at: new Date(now - 1000 * 60 * 18 + 11010).toISOString(),
        },
      },
      {
        id: uuidLike(),
        name: "Flaky Endpoint Resilience Test",
        target_url: "http://demo-target:8080/flaky?error_rate=0.15",
        method: "GET",
        total_requests: 4000,
        concurrency: 80,
        timeout_seconds: 5,
        status: "COMPLETED",
        created_at: new Date(now - 1000 * 60 * 8).toISOString(),
        profile: PRESETS.flaky.profile,
        result: {
          total_requests_sent: 4000,
          successful_requests: 3428,
          failed_requests: 572,
          avg_latency_ms: 61.8,
          p50_latency_ms: 41.5,
          p95_latency_ms: 164.0,
          p99_latency_ms: 388.4,
          requests_per_second: 534.2,
          total_bytes_received: 1_942_300,
          error_distribution: { http_5xx: 468, timeout: 81, connection_error: 23 },
          started_at: new Date(now - 1000 * 60 * 8).toISOString(),
          completed_at: new Date(now - 1000 * 60 * 8 + 7488).toISOString(),
        },
      },
      {
        id: uuidLike(),
        name: "Local Demo Target Smoke",
        target_url: "http://demo-target:8080/fast",
        method: "GET",
        total_requests: 5000,
        concurrency: 100,
        timeout_seconds: 10,
        status: "COMPLETED",
        created_at: new Date(now - 1000 * 60 * 3).toISOString(),
        profile: PRESETS.local.profile,
        result: {
          total_requests_sent: 5000,
          successful_requests: 4992,
          failed_requests: 8,
          avg_latency_ms: 13.7,
          p50_latency_ms: 10.8,
          p95_latency_ms: 26.4,
          p99_latency_ms: 51.9,
          requests_per_second: 1294.8,
          total_bytes_received: 1_620_400,
          error_distribution: { timeout: 8 },
          started_at: new Date(now - 1000 * 60 * 3).toISOString(),
          completed_at: new Date(now - 1000 * 60 * 3 + 3861).toISOString(),
        },
      },
    ];

    state.tests = seeds.map(({ profile, result, ...rest }) => rest).reverse();
    state.results.clear();
    state.seriesByTest.clear();

    seeds.forEach((s) => {
      state.results.set(s.id, { test_id: s.id, ...s.result });
      state.seriesByTest.set(s.id, buildHistoricalSeries(s.profile));
    });

    state.selectedTestId = state.tests[0].id;
    state.stats = {
      total_tests: state.tests.length,
      running_tests: 0,
      queue_depth: 0,
    };

    const wf = state.workerFleet;
    wf.currentReplicas = MIN_PODS;
    wf.desiredReplicas = MIN_PODS;
    wf.busyCount = 0;
    wf.cooldownRemaining = 0;
    wf.labels = Array.from({ length: 12 }, (_, i) => `-${(12 - i) * 5}s`);
    wf.replicasHistory = [2, 2, 4, 6, 6, 5, 4, 3, 2, 2, 2, 2];
    wf.queueHistory = [0, 6, 12, 10, 6, 2, 0, 0, 0, 0, 0, 0];
    wf.events = [
      `[${shortStamp()}] Autoscaler reconciled: 2/10 worker pods ready (queue_depth=0)`,
      `[${shortStamp()}] Demo dataset loaded — click "Launch Load Test" to simulate live traffic`,
    ];
  }

  function logAutoscalerEvent(msg) {
    state.workerFleet.events.unshift(`[${shortStamp()}] ${msg}`);
    if (state.workerFleet.events.length > 6) {
      state.workerFleet.events.length = 6;
    }
    renderAutoscalerLog();
  }

  // ── Chart Initialization ─────────────────────────────────────────────────
  function initCharts() {
    if (typeof window.Chart === "undefined") {
      return;
    }

    const commonGrid = { color: "rgba(148, 163, 184, 0.08)" };
    const commonTick = { color: "#94a3b8", font: { family: "JetBrains Mono", size: 10 } };

    state.charts.telemetry = new Chart($("telemetryChart"), {
      type: "line",
      data: {
        labels: [],
        datasets: [
          {
            label: "RPS",
            data: [],
            borderColor: "#22d3ee",
            backgroundColor: "rgba(34, 211, 238, 0.14)",
            yAxisID: "yRps",
            tension: 0.35,
            fill: true,
            borderWidth: 2,
            pointRadius: 2,
          },
          {
            label: "p50 (ms)",
            data: [],
            borderColor: "#34d399",
            yAxisID: "yLat",
            tension: 0.35,
            borderWidth: 2,
            pointRadius: 1.5,
          },
          {
            label: "p95 (ms)",
            data: [],
            borderColor: "#fbbf24",
            yAxisID: "yLat",
            tension: 0.35,
            borderWidth: 2,
            pointRadius: 1.5,
          },
          {
            label: "p99 (ms)",
            data: [],
            borderColor: "#f87171",
            yAxisID: "yLat",
            tension: 0.35,
            borderWidth: 2,
            borderDash: [5, 4],
            pointRadius: 1.5,
          },
        ],
      },
      options: {
        responsive: true,
        maintainAspectRatio: false,
        interaction: { mode: "index", intersect: false },
        plugins: {
          legend: {
            labels: { color: "#cbd5e1", boxWidth: 10, usePointStyle: true, font: { size: 11 } },
          },
        },
        scales: {
          x: { grid: commonGrid, ticks: commonTick },
          yRps: {
            type: "linear",
            position: "left",
            beginAtZero: true,
            grid: commonGrid,
            ticks: commonTick,
            title: { display: true, text: "Requests / sec", color: "#64748b", font: { size: 11 } },
          },
          yLat: {
            type: "linear",
            position: "right",
            beginAtZero: true,
            grid: { drawOnChartArea: false },
            ticks: commonTick,
            title: { display: true, text: "Latency (ms)", color: "#64748b", font: { size: 11 } },
          },
        },
      },
    });

    state.charts.autoscaler = new Chart($("autoscalerChart"), {
      type: "line",
      data: {
        labels: [],
        datasets: [
          {
            label: "Worker Pods",
            data: [],
            borderColor: "#a78bfa",
            backgroundColor: "rgba(167, 139, 250, 0.16)",
            stepped: true,
            fill: true,
            borderWidth: 2,
            pointRadius: 0,
            yAxisID: "yPods",
          },
          {
            label: "Queue Depth",
            data: [],
            borderColor: "#fbbf24",
            tension: 0.25,
            borderWidth: 1.75,
            pointRadius: 0,
            yAxisID: "yQueue",
          },
        ],
      },
      options: {
        responsive: true,
        maintainAspectRatio: false,
        interaction: { mode: "index", intersect: false },
        plugins: {
          legend: {
            labels: { color: "#cbd5e1", boxWidth: 9, usePointStyle: true, font: { size: 10 } },
          },
        },
        scales: {
          x: { grid: commonGrid, ticks: { ...commonTick, maxTicksLimit: 6 } },
          yPods: {
            type: "linear",
            position: "left",
            min: 0,
            max: MAX_PODS + 1,
            grid: commonGrid,
            ticks: { ...commonTick, stepSize: 2 },
          },
          yQueue: {
            type: "linear",
            position: "right",
            min: 0,
            suggestedMax: 12,
            grid: { drawOnChartArea: false },
            ticks: commonTick,
          },
        },
      },
    });

    state.charts.distribution = new Chart($("distributionChart"), {
      type: "doughnut",
      data: {
        labels: [],
        datasets: [
          {
            data: [],
            backgroundColor: ["#34d399", "#fbbf24", "#f87171", "#a78bfa", "#38bdf8", "#fb7185"],
            borderColor: "#111827",
            borderWidth: 2,
          },
        ],
      },
      options: {
        responsive: true,
        maintainAspectRatio: false,
        cutout: "66%",
        plugins: {
          legend: { display: false },
        },
      },
    });
  }

  // ── Rendering ────────────────────────────────────────────────────────────
  function renderModeUI() {
    const badge = $("modeBadge");
    const label = $("modeBadgeLabel");
    if (state.mode === "live") {
      badge.className = "mode-badge mode-live";
      label.textContent = "Live API";
      $("demoBanner").classList.add("hidden");
      $("liveBanner").classList.remove("hidden");
      $("liveEndpointLabel").textContent = state.apiBase || window.location.origin;
    } else {
      badge.className = "mode-badge mode-demo";
      label.textContent = "Demo Mode";
      $("demoBanner").classList.remove("hidden");
      $("liveBanner").classList.add("hidden");
    }
  }

  function renderKpis() {
    const totalTests = state.stats.total_tests || state.tests.length;
    const runningTests =
      state.mode === "live"
        ? state.stats.running_tests
        : state.tests.filter((t) => t.status === "RUNNING").length;

    const selectedResult = state.selectedTestId ? state.results.get(state.selectedTestId) : null;
    const selectedSeries = state.selectedTestId ? state.seriesByTest.get(state.selectedTestId) : null;

    let peakRps = selectedResult ? selectedResult.requests_per_second : 0;
    if (selectedSeries && selectedSeries.rps.length) {
      peakRps = Math.max(peakRps, ...selectedSeries.rps);
    }

    let successRate = "—";
    if (selectedResult && selectedResult.total_requests_sent > 0) {
      const pct = (selectedResult.successful_requests / selectedResult.total_requests_sent) * 100;
      successRate = `${pct.toFixed(1)}%`;
    }

    $("kpiTotalTests").textContent = formatNumber(totalTests);
    $("kpiActiveTests").textContent = formatNumber(runningTests);
    $("kpiQueueDepth").textContent = formatNumber(state.stats.queue_depth);
    $("kpiWorkers").textContent = `${state.workerFleet.currentReplicas} / ${MAX_PODS}`;
    $("kpiWorkersMeta").textContent =
      state.workerFleet.busyCount > 0
        ? `${state.workerFleet.busyCount} busy executing batches`
        : state.workerFleet.cooldownRemaining > 0
        ? `Scale-down cooldown (${state.workerFleet.cooldownRemaining} ticks)`
        : "Autoscaler idle";
    $("kpiPeakRps").innerHTML = `${formatNumber(Math.round(peakRps))} <span class="unit">rps</span>`;
    $("kpiSuccessRate").textContent = successRate;
  }

  function renderPodGrid() {
    const grid = $("podGrid");
    const { currentReplicas, desiredReplicas, busyCount, cooldownRemaining } = state.workerFleet;
    const html = [];

    for (let i = 1; i <= MAX_PODS; i += 1) {
      let cls = "off";
      let statusText = "scaled 0";
      if (i <= currentReplicas) {
        if (i <= busyCount) {
          cls = "busy";
          statusText = "busy";
        } else {
          cls = "idle";
          statusText = "idle";
        }
      } else if (i <= desiredReplicas) {
        cls = "scaling";
        statusText = "starting";
      }
      html.push(
        `<div class="pod-tile ${cls}">worker-${String(i).padStart(2, "0")}<span class="pod-state">${statusText}</span></div>`
      );
    }

    grid.innerHTML = html.join("");

    const cd = $("cooldownBadge");
    if (desiredReplicas > currentReplicas) {
      cd.className = "pill pill-active";
      cd.textContent = `Scaling → ${desiredReplicas}`;
    } else if (cooldownRemaining > 0) {
      cd.className = "pill pill-warn";
      cd.textContent = `Cooldown: ${(cooldownRemaining * 0.5).toFixed(1)}s`;
    } else {
      cd.className = "pill pill-idle";
      cd.textContent = "Cooldown: ready";
    }
  }

  function renderAutoscalerLog() {
    const el = $("autoscalerLog");
    el.innerHTML = state.workerFleet.events.map((line) => `<div>${escapeHtml(line)}</div>`).join("");
  }

  function renderTelemetryCharts() {
    const test = state.tests.find((t) => t.id === state.selectedTestId) || state.tests[0];
    const series = test ? state.seriesByTest.get(test.id) : null;
    const result = test ? state.results.get(test.id) : null;

    if (test) {
      $("telemetryChartTitle").textContent = `${test.name} — Throughput & Latency`;
      $("telemetryChartSub").textContent = `${test.method} ${test.target_url} • ${formatNumber(test.total_requests)} reqs @ concurrency ${test.concurrency}`;
      const pill = $("streamStatusPill");
      if (test.status === "RUNNING") {
        pill.className = "pill pill-active";
        pill.textContent = "Live Stream";
      } else if (test.status === "COMPLETED") {
        pill.className = "pill pill-ok";
        pill.textContent = "Completed";
      } else {
        pill.className = "pill pill-idle";
        pill.textContent = test.status;
      }
    }

    if (state.charts.telemetry) {
      const c = state.charts.telemetry;
      c.data.labels = series ? series.labels : [];
      c.data.datasets[0].data = series ? series.rps : [];
      c.data.datasets[1].data = series ? series.p50 : [];
      c.data.datasets[2].data = series ? series.p95 : [];
      c.data.datasets[3].data = series ? series.p99 : [];
      c.update("none");
    }

    if (state.charts.autoscaler) {
      const ac = state.charts.autoscaler;
      ac.data.labels = state.workerFleet.labels;
      ac.data.datasets[0].data = state.workerFleet.replicasHistory;
      ac.data.datasets[1].data = state.workerFleet.queueHistory;
      ac.update("none");
    }

    if (state.charts.distribution) {
      const labels = [];
      const data = [];
      if (result) {
        labels.push("2xx/3xx OK");
        data.push(result.successful_requests);
        const errs = result.error_distribution || {};
        Object.entries(errs).forEach(([k, v]) => {
          if (v > 0) {
            labels.push(k);
            data.push(v);
          }
        });
        if (Object.keys(errs).length === 0 && result.failed_requests > 0) {
          labels.push("failed");
          data.push(result.failed_requests);
        }
      }

      const dc = state.charts.distribution;
      dc.data.labels = labels;
      dc.data.datasets[0].data = data;
      dc.update("none");

      const colors = dc.data.datasets[0].backgroundColor;
      const legendEl = $("distributionLegend");
      if (!data.length) {
        legendEl.innerHTML = `<span class="dist-legend-item">No results yet</span>`;
      } else {
        legendEl.innerHTML = labels
          .map(
            (lbl, i) =>
              `<span class="dist-legend-item"><span class="swatch" style="background:${colors[i % colors.length]}"></span>${escapeHtml(lbl)}: <strong>${formatNumber(data[i])}</strong></span>`
          )
          .join("");
      }
    }
  }

  function renderInspector() {
    const panel = $("resultsInspector");
    const test = state.tests.find((t) => t.id === state.selectedTestId);
    const result = test ? state.results.get(test.id) : null;

    if (!test || !result) {
      panel.classList.add("hidden");
      return;
    }

    panel.classList.remove("hidden");
    $("inspectorTitle").textContent = test.name;
    const badge = $("inspectorStatusBadge");
    badge.textContent = test.status;
    badge.className = `status-badge status-${test.status}`;
    $("inspectorMeta").textContent = `${test.method} ${test.target_url} • id=${test.id}`;

    const rate =
      result.total_requests_sent > 0
        ? ((result.successful_requests / result.total_requests_sent) * 100).toFixed(2)
        : "0.00";

    $("resTotalSent").textContent = formatNumber(result.total_requests_sent);
    $("resSuccessRate").textContent = `${rate}%`;
    $("resRps").textContent = `${formatNumber(result.requests_per_second)} /s`;
    $("resAvg").textContent = `${Number(result.avg_latency_ms || 0).toFixed(1)} ms`;
    $("resP50").textContent = `${Number(result.p50_latency_ms || 0).toFixed(1)} ms`;
    $("resP95").textContent = `${Number(result.p95_latency_ms || 0).toFixed(1)} ms`;
    $("resP99").textContent = `${Number(result.p99_latency_ms || 0).toFixed(1)} ms`;
    $("resBytes").textContent = formatBytes(result.total_bytes_received);

    const errEntries = Object.entries(result.error_distribution || {}).filter(([, v]) => v > 0);
    $("inspectorErrors").innerHTML = errEntries.length
      ? errEntries.map(([k, v]) => `<span class="err-chip">${escapeHtml(k)}: ${formatNumber(v)}</span>`).join("")
      : `<span class="pill pill-ok">Zero errors classified</span>`;
  }

  function renderTable() {
    const body = $("testsTableBody");
    const empty = $("emptyTestsState");
    const filtered = state.tests.filter((t) => state.filter === "ALL" || t.status === state.filter);

    if (!filtered.length) {
      body.innerHTML = "";
      empty.classList.remove("hidden");
      return;
    }

    empty.classList.add("hidden");
    body.innerHTML = filtered
      .map((t) => {
        const selected = t.id === state.selectedTestId ? "selected" : "";
        const canCancel = t.status === "RUNNING" || t.status === "PENDING";
        return `
          <tr data-id="${escapeHtml(t.id)}" class="${selected}">
            <td><strong>${escapeHtml(t.name)}</strong></td>
            <td><span class="truncate-url" title="${escapeHtml(t.target_url)}">${escapeHtml(t.target_url)}</span></td>
            <td><span class="method-badge">${escapeHtml(t.method)}</span></td>
            <td class="mono">${formatNumber(t.total_requests)} / ${formatNumber(t.concurrency)}c</td>
            <td><span class="status-badge status-${escapeHtml(t.status)}">${escapeHtml(t.status)}</span></td>
            <td class="mono" style="color:var(--text-muted)">${escapeHtml(formatTime(t.created_at))}</td>
            <td class="align-right">
              <div class="row-actions">
                ${canCancel ? `<button type="button" class="btn btn-danger btn-sm" data-action="cancel" data-id="${escapeHtml(t.id)}">Cancel</button>` : ""}
                <button type="button" class="btn btn-ghost btn-sm" data-action="inspect" data-id="${escapeHtml(t.id)}">Results</button>
              </div>
            </td>
          </tr>
        `;
      })
      .join("");
  }

  function renderAll() {
    renderModeUI();
    renderKpis();
    renderPodGrid();
    renderAutoscalerLog();
    renderTelemetryCharts();
    renderInspector();
    renderTable();
  }

  function showFeedback(message, isError = false) {
    const el = $("formFeedback");
    el.textContent = message;
    el.className = `form-feedback ${isError ? "err" : "ok"}`;
    clearTimeout(showFeedback._timer);
    showFeedback._timer = setTimeout(() => el.classList.add("hidden"), 4500);
  }

  // ── Demo Mode Simulation Engine ──────────────────────────────────────────
  function stopSimulation() {
    if (state.simTimer) {
      clearInterval(state.simTimer);
      state.simTimer = null;
    }
    state.activeSim = null;
  }

  function launchDemoTest(payload) {
    if (state.activeSim) {
      cancelDemoTest(state.activeSim.id);
    }

    const matchingPreset = Object.values(PRESETS).find((p) => p.name === payload.name);
    const isFlaky = /flaky/i.test(payload.target_url);
    const profile = matchingPreset
      ? matchingPreset.profile
      : isFlaky
      ? PRESETS.flaky.profile
      : {
          baseRps: Math.min(2400, Math.max(250, payload.concurrency * 9.5)),
          p50: Math.max(12, Math.round(payload.concurrency * 0.28)),
          p95: Math.max(35, Math.round(payload.concurrency * 0.72)),
          p99: Math.max(70, Math.round(payload.concurrency * 1.45)),
          errorRate: payload.concurrency > 300 ? 0.03 : 0.008,
          errorTypes: ["timeout", "connection_error"],
        };

    const id = uuidLike();
    const test = {
      id,
      name: payload.name,
      target_url: payload.target_url,
      method: payload.method,
      total_requests: payload.total_requests,
      concurrency: payload.concurrency,
      timeout_seconds: payload.timeout_seconds,
      status: "RUNNING",
      created_at: new Date().toISOString(),
    };

    const totalTicks = 18;
    const batches = Math.min(MAX_PODS * 2, Math.max(4, Math.ceil(payload.concurrency / 25)));

    state.tests.unshift(test);
    state.selectedTestId = id;
    state.stats.total_tests = state.tests.length;
    state.seriesByTest.set(id, { labels: [], rps: [], p50: [], p95: [], p99: [] });
    state.results.set(id, {
      test_id: id,
      total_requests_sent: 0,
      successful_requests: 0,
      failed_requests: 0,
      avg_latency_ms: 0,
      p50_latency_ms: 0,
      p95_latency_ms: 0,
      p99_latency_ms: 0,
      requests_per_second: 0,
      total_bytes_received: 0,
      error_distribution: {},
      started_at: new Date().toISOString(),
      completed_at: null,
    });

    state.activeSim = {
      id,
      tick: 0,
      totalTicks,
      remainingBatches: batches,
      sent: 0,
      ok: 0,
      fail: 0,
      bytes: 0,
      errors: {},
      profile,
      targetRequests: payload.total_requests,
      sumRps: 0,
    };

    state.stats.queue_depth = batches;
    logAutoscalerEvent(`Published ${batches} task batches to loadforge:tasks`);
    showFeedback(`Launched simulated test "${payload.name}" (${batches} Redis Streams batches).`);
    renderAll();

    state.simTimer = setInterval(stepSimulation, 500);
  }

  function stepSimulation() {
    const sim = state.activeSim;
    if (!sim) {
      stopSimulation();
      return;
    }

    const test = state.tests.find((t) => t.id === sim.id);
    if (!test || test.status !== "RUNNING") {
      stopSimulation();
      return;
    }

    sim.tick += 1;
    const progress = sim.tick / sim.totalTicks;
    const wf = state.workerFleet;

    // Drain simulated queue & drive autoscaler loop
    if (sim.remainingBatches > 0) {
      const drained = Math.max(1, Math.min(sim.remainingBatches, Math.ceil(wf.currentReplicas / 2)));
      sim.remainingBatches -= drained;
    }
    state.stats.queue_depth = sim.remainingBatches;

    const calculated = Math.ceil(sim.remainingBatches / TASKS_PER_WORKER);
    const desired = Math.max(MIN_PODS, Math.min(MAX_PODS, calculated));
    wf.desiredReplicas = desired;

    if (desired > wf.currentReplicas) {
      wf.currentReplicas = Math.min(MAX_PODS, wf.currentReplicas + 2);
      wf.cooldownRemaining = 0;
      logAutoscalerEvent(`SCALE UP → ${wf.currentReplicas} pods (queue_depth=${sim.remainingBatches})`);
    } else if (desired < wf.currentReplicas) {
      if (wf.cooldownRemaining <= 0) {
        wf.cooldownRemaining = COOLDOWN_TICKS;
        logAutoscalerEvent(`Scale-down pending (target=${desired}, cooldown started)`);
      } else {
        wf.cooldownRemaining -= 1;
        if (wf.cooldownRemaining === 0) {
          wf.currentReplicas = Math.max(desired, wf.currentReplicas - 1);
          logAutoscalerEvent(`SCALE DOWN → ${wf.currentReplicas} pods after cooldown`);
        }
      }
    }

    wf.busyCount = sim.remainingBatches > 0 ? wf.currentReplicas : Math.max(1, Math.floor(wf.currentReplicas / 2));
    wf.labels.push(shortStamp());
    wf.replicasHistory.push(wf.currentReplicas);
    wf.queueHistory.push(sim.remainingBatches);
    if (wf.labels.length > 18) {
      wf.labels.shift();
      wf.replicasHistory.shift();
      wf.queueHistory.shift();
    }

    // Generate telemetry point scaled by active workers
    const workerFactor = wf.currentReplicas / 4;
    const ramp = progress < 0.2 ? 0.55 + progress * 2.2 : progress > 0.85 ? 0.82 : 1.0;
    const rps = Math.round(sim.profile.baseRps * Math.min(1.6, Math.max(0.55, workerFactor)) * ramp * (0.9 + Math.random() * 0.2));
    const p50 = +(sim.profile.p50 * (0.92 + Math.random() * 0.2)).toFixed(1);
    const p95 = +(sim.profile.p95 * (0.9 + Math.random() * 0.28)).toFixed(1);
    const p99 = +(sim.profile.p99 * (0.88 + Math.random() * 0.35)).toFixed(1);

    const series = state.seriesByTest.get(sim.id);
    series.labels.push(shortStamp());
    series.rps.push(rps);
    series.p50.push(p50);
    series.p95.push(p95);
    series.p99.push(p99);
    sim.sumRps += rps;

    const targetSoFar = Math.round(sim.targetRequests * progress);
    const delta = Math.max(0, targetSoFar - sim.sent);
    const fails = Math.round(delta * sim.profile.errorRate * (0.6 + Math.random() * 0.8));
    const actualFails = Math.min(delta, fails);
    const actualOk = delta - actualFails;

    sim.sent += delta;
    sim.ok += actualOk;
    sim.fail += actualFails;
    sim.bytes += actualOk * 1024;

    if (actualFails > 0) {
      const errType = sim.profile.errorTypes[Math.floor(Math.random() * sim.profile.errorTypes.length)];
      sim.errors[errType] = (sim.errors[errType] || 0) + actualFails;
    }

    const res = state.results.get(sim.id);
    res.total_requests_sent = sim.sent;
    res.successful_requests = sim.ok;
    res.failed_requests = sim.fail;
    res.avg_latency_ms = +((p50 * 0.72 + p95 * 0.28)).toFixed(1);
    res.p50_latency_ms = p50;
    res.p95_latency_ms = p95;
    res.p99_latency_ms = Math.max(res.p99_latency_ms, p99);
    res.requests_per_second = +(sim.sumRps / sim.tick).toFixed(1);
    res.total_bytes_received = sim.bytes;
    res.error_distribution = { ...sim.errors };

    if (sim.tick >= sim.totalTicks) {
      test.status = "COMPLETED";
      res.completed_at = new Date().toISOString();
      wf.busyCount = 0;
      wf.desiredReplicas = MIN_PODS;
      state.stats.queue_depth = 0;
      logAutoscalerEvent(`Test "${test.name}" aggregated → status=COMPLETED`);
      stopSimulation();
    }

    renderAll();
  }

  function cancelDemoTest(testId) {
    const test = state.tests.find((t) => t.id === testId);
    if (!test) return;
    test.status = "CANCELLED";
    if (state.activeSim && state.activeSim.id === testId) {
      stopSimulation();
      state.workerFleet.busyCount = 0;
      state.stats.queue_depth = 0;
    }
    logAutoscalerEvent(`Cancelled test "${test.name}"`);
    renderAll();
  }

  // ── Live API Integration ─────────────────────────────────────────────────
  async function probeBackend() {
    const host = window.location.hostname;
    const params = new URLSearchParams(window.location.search);
    if (params.get("mode") === "demo") return false;
    if (!state.apiBase && (host.endsWith("github.io") || window.location.protocol === "file:")) {
      return false;
    }

    const controller = new AbortController();
    const timeout = setTimeout(() => controller.abort(), 1600);
    try {
      const res = await fetch(getApiUrl("/readyz"), { signal: controller.signal });
      if (!res.ok) return false;
      const data = await res.json();
      updateHealthPills(data.checks || {});
      return true;
    } catch {
      return false;
    } finally {
      clearTimeout(timeout);
    }
  }

  function updateHealthPills(checks) {
    const el = $("liveHealthPills");
    el.innerHTML = Object.entries(checks)
      .map(
        ([name, ok]) =>
          `<span class="pill ${ok ? "pill-ok" : "pill-warn"}">${escapeHtml(name)}: ${ok ? "ok" : "down"}</span>`
      )
      .join("");
  }

  async function refreshLiveData() {
    try {
      const [statsRes, testsRes] = await Promise.all([
        fetch(getApiUrl("/api/v1/stats"), { headers: getHeaders() }),
        fetch(getApiUrl("/api/v1/tests?limit=50"), { headers: getHeaders() }),
      ]);

      if (statsRes.status === 401 || testsRes.status === 401) {
        showFeedback("API returned 401 Unauthorized. Set X-API-Key in API Settings.", true);
        return;
      }

      if (statsRes.ok) {
        state.stats = await statsRes.json();
        const wf = state.workerFleet;
        const desired = Math.max(MIN_PODS, Math.min(MAX_PODS, Math.ceil((state.stats.queue_depth || 0) / TASKS_PER_WORKER)));
        wf.desiredReplicas = desired;
        wf.currentReplicas = state.stats.running_tests > 0 ? Math.max(MIN_PODS, desired) : MIN_PODS;
        wf.busyCount = state.stats.running_tests > 0 ? wf.currentReplicas : 0;
        wf.labels.push(shortStamp());
        wf.replicasHistory.push(wf.currentReplicas);
        wf.queueHistory.push(state.stats.queue_depth || 0);
        if (wf.labels.length > 18) {
          wf.labels.shift();
          wf.replicasHistory.shift();
          wf.queueHistory.shift();
        }
      }

      if (testsRes.ok) {
        state.tests = await testsRes.json();
        if (!state.selectedTestId && state.tests.length) {
          state.selectedTestId = state.tests[0].id;
        }
        if (state.selectedTestId) {
          await fetchLiveResult(state.selectedTestId);
        }
      }

      renderAll();
    } catch (err) {
      showFeedback(`Live refresh failed: ${err.message}`, true);
    }
  }

  async function fetchLiveResult(testId) {
    try {
      const res = await fetch(getApiUrl(`/api/v1/tests/${testId}/results`), { headers: getHeaders() });
      if (!res.ok) return;
      const data = await res.json();
      state.results.set(testId, data);

      if (!state.seriesByTest.has(testId)) {
        state.seriesByTest.set(testId, {
          labels: ["start", "p50", "p95", "p99", "end"],
          rps: [0, data.requests_per_second, data.requests_per_second, data.requests_per_second, 0],
          p50: [0, data.p50_latency_ms, data.p50_latency_ms, data.p50_latency_ms, 0],
          p95: [0, data.p95_latency_ms, data.p95_latency_ms, data.p95_latency_ms, 0],
          p99: [0, data.p99_latency_ms, data.p99_latency_ms, data.p99_latency_ms, 0],
        });
      }
    } catch {
      // Test may still be running without aggregated results yet
    }
  }

  async function switchToMode(mode) {
    stopSimulation();
    if (state.livePollTimer) {
      clearInterval(state.livePollTimer);
      state.livePollTimer = null;
    }

    state.mode = mode;
    if (mode === "live") {
      state.tests = [];
      state.results.clear();
      state.seriesByTest.clear();
      state.selectedTestId = null;
      state.workerFleet.labels = [];
      state.workerFleet.replicasHistory = [];
      state.workerFleet.queueHistory = [];
      state.workerFleet.events = [`[${shortStamp()}] Connected to Live Orchestrator API`];
      await refreshLiveData();
      state.livePollTimer = setInterval(refreshLiveData, 2500);
    } else {
      seedDemoData();
      renderAll();
    }
  }

  // ── Event Wiring ─────────────────────────────────────────────────────────
  function wireEvents() {
    // Presets
    document.querySelectorAll(".chip[data-preset]").forEach((btn) => {
      btn.addEventListener("click", () => {
        const p = PRESETS[btn.dataset.preset];
        if (!p) return;
        $("testName").value = p.name;
        $("targetUrl").value = p.target_url;
        $("httpMethod").value = p.method;
        $("totalRequests").value = p.total_requests;
        $("concurrency").value = p.concurrency;
        $("timeoutSeconds").value = p.timeout_seconds;
      });
    });

    // Launch form
    $("createTestForm").addEventListener("submit", async (e) => {
      e.preventDefault();
      const payload = {
        name: $("testName").value.trim(),
        target_url: $("targetUrl").value.trim(),
        method: $("httpMethod").value,
        total_requests: Number($("totalRequests").value),
        concurrency: Number($("concurrency").value),
        timeout_seconds: Number($("timeoutSeconds").value),
      };

      if (state.mode === "demo") {
        launchDemoTest(payload);
        return;
      }

      $("launchBtn").disabled = true;
      try {
        const res = await fetch(getApiUrl("/api/v1/tests"), {
          method: "POST",
          headers: getHeaders(true),
          body: JSON.stringify(payload),
        });
        const data = await res.json();
        if (!res.ok) {
          showFeedback(data.detail || `Error HTTP ${res.status}`, true);
          return;
        }
        state.selectedTestId = data.id;
        showFeedback(`Queued load test "${data.name}" (${data.id.slice(0, 8)}…)`);
        await refreshLiveData();
      } catch (err) {
        showFeedback(`Failed to reach Orchestrator: ${err.message}`, true);
      } finally {
        $("launchBtn").disabled = false;
      }
    });

    // Filters
    document.querySelectorAll(".filter-btn[data-filter]").forEach((btn) => {
      btn.addEventListener("click", () => {
        document.querySelectorAll(".filter-btn").forEach((b) => b.classList.remove("active"));
        btn.classList.add("active");
        state.filter = btn.dataset.filter;
        renderTable();
      });
    });

    // Table actions
    $("testsTableBody").addEventListener("click", async (e) => {
      const actionBtn = e.target.closest("button[data-action]");
      if (actionBtn) {
        const { action, id } = actionBtn.dataset;
        if (action === "cancel") {
          if (state.mode === "demo") {
            cancelDemoTest(id);
          } else {
            const res = await fetch(getApiUrl(`/api/v1/tests/${id}/cancel`), {
              method: "POST",
              headers: getHeaders(),
            });
            if (res.ok) {
              showFeedback("Test cancellation requested.");
              await refreshLiveData();
            } else {
              showFeedback(`Cancel failed (HTTP ${res.status})`, true);
            }
          }
          return;
        }
        if (action === "inspect") {
          state.selectedTestId = id;
          if (state.mode === "live") await fetchLiveResult(id);
          renderAll();
          $("resultsInspector").scrollIntoView({ behavior: "smooth", block: "nearest" });
          return;
        }
      }

      const row = e.target.closest("tr[data-id]");
      if (row) {
        state.selectedTestId = row.dataset.id;
        if (state.mode === "live") await fetchLiveResult(row.dataset.id);
        renderAll();
      }
    });

    $("closeInspectorBtn").addEventListener("click", () => {
      $("resultsInspector").classList.add("hidden");
    });

    // Mode toggle & API settings popover
    const popover = $("apiSettingsPopover");
    const togglePopover = () => {
      const willOpen = popover.classList.contains("hidden");
      popover.classList.toggle("hidden", !willOpen);
      $("settingsToggle").setAttribute("aria-expanded", String(willOpen));
    };

    $("settingsToggle").addEventListener("click", togglePopover);
    $("bannerConnectBtn").addEventListener("click", () => {
      popover.classList.remove("hidden");
      $("settingsToggle").setAttribute("aria-expanded", "true");
    });

    $("modeBadge").addEventListener("click", async () => {
      if (state.mode === "demo") {
        const reachable = await probeBackend();
        if (reachable) {
          await switchToMode("live");
        } else {
          popover.classList.remove("hidden");
          $("settingsStatus").textContent = "No Orchestrator reachable yet. Enter URL or run docker compose up.";
        }
      } else {
        await switchToMode("demo");
      }
    });

    $("saveSettingsBtn").addEventListener("click", async () => {
      state.apiBase = $("apiBaseUrl").value.trim();
      state.apiKey = $("apiKeyInput").value.trim();
      sessionStorage.setItem("loadforge_api_base", state.apiBase);
      sessionStorage.setItem("loadforge_api_key", state.apiKey);
      $("settingsStatus").textContent = "Checking /readyz...";

      const ok = await probeBackend();
      if (ok) {
        $("settingsStatus").textContent = "Connected! Switched to Live API mode.";
        popover.classList.add("hidden");
        await switchToMode("live");
      } else {
        $("settingsStatus").textContent = "Could not reach /readyz. Staying in current mode.";
      }
    });

    $("useDemoBtn").addEventListener("click", async () => {
      popover.classList.add("hidden");
      await switchToMode("demo");
    });

    document.addEventListener("click", (e) => {
      if (
        !popover.classList.contains("hidden") &&
        !popover.contains(e.target) &&
        e.target !== $("settingsToggle") &&
        e.target !== $("bannerConnectBtn") &&
        !$("modeBadge").contains(e.target)
      ) {
        popover.classList.add("hidden");
        $("settingsToggle").setAttribute("aria-expanded", "false");
      }
    });
  }

  // ── Boot ─────────────────────────────────────────────────────────────────
  async function boot() {
    $("apiBaseUrl").value = state.apiBase;
    $("apiKeyInput").value = state.apiKey;

    initCharts();
    wireEvents();

    const liveAvailable = await probeBackend();
    if (liveAvailable) {
      await switchToMode("live");
    } else {
      seedDemoData();
      renderAll();
    }
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", boot);
  } else {
    boot();
  }
})();
