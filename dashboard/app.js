/* LoadForge Dashboard */
(() => {
  "use strict";

  const SCENARIOS = {
    fast: {
      name: "Fast server",
      description: "Sends 2,500 visits from 40 people at once to a healthy server.",
      target_url: "http://demo-target:8080/fast",
      method: "GET",
      total_requests: 2500,
      concurrency: 40,
      timeout_seconds: 10,
      profile: {
        baseRps: 980,
        waitMs: 18,
        p50: 14,
        p95: 32,
        p99: 54,
        errorRate: 0.002,
        errorTypes: ["timeout"],
      },
    },
    spike: {
      name: "Big traffic spike",
      description: "Sends 15,000 visits from 300 people at once so extra workers start automatically.",
      target_url: "https://api.example.com/checkout",
      method: "POST",
      total_requests: 15000,
      concurrency: 300,
      timeout_seconds: 15,
      profile: {
        baseRps: 1480,
        waitMs: 64,
        p50: 48,
        p95: 138,
        p99: 265,
        errorRate: 0.015,
        errorTypes: ["timeout", "connection_error"],
      },
    },
    flaky: {
      name: "Slow and flaky server",
      description: "Sends 4,000 visits from 80 people at once to an overloaded server to surface errors.",
      target_url: "http://demo-target:8080/flaky?error_rate=0.15",
      method: "GET",
      total_requests: 4000,
      concurrency: 80,
      timeout_seconds: 10,
      profile: {
        baseRps: 520,
        waitMs: 92,
        p50: 54,
        p95: 184,
        p99: 390,
        errorRate: 0.145,
        errorTypes: ["http_5xx", "timeout", "connection_error"],
      },
    },
  };

  const MIN_WORKERS = 2;
  const MAX_WORKERS = 10;
  const TASKS_PER_WORKER = 2;
  const COOLDOWN_TICKS = 5;
  const PAGE_SIZE = 5;

  const params = new URLSearchParams(window.location.search);

  const state = {
    mode: params.get("mode") === "live" ? "live" : "demo",
    scenario: "fast",
    customOpen: false,
    chartTab: params.get("chart") === "workers" ? "workers" : "speed",
    filter: ["all", "running", "failed"].includes(params.get("filter"))
      ? params.get("filter")
      : "all",
    selectedTestId: params.get("test") || null,
    showAll: false,
    loading: false,
    apiBase: sessionStorage.getItem("loadforge_api_base") || "",
    apiKey: sessionStorage.getItem("loadforge_api_key") || "",
    tests: [],
    results: new Map(),
    seriesByTest: new Map(),
    queueDepth: 0,
    workers: MIN_WORKERS,
    runningCount: 0,
    activeSim: null,
    simTimer: null,
    livePollTimer: null,
    chart: null,
  };

  const $ = (id) => document.getElementById(id);

  function escapeHtml(value) {
    return String(value ?? "")
      .replaceAll("&", "&amp;")
      .replaceAll("<", "&lt;")
      .replaceAll(">", "&gt;")
      .replaceAll('"', "&quot;")
      .replaceAll("'", "&#39;");
  }

  function fmt(num) {
    return Math.round(Number(num || 0)).toLocaleString();
  }

  function fmtPct(num) {
    const val = Number(num || 0);
    if (val === 0) return "0%";
    return val < 1 ? `${val.toFixed(1)}%` : `${val.toFixed(1)}%`;
  }

  function uuid() {
    if (crypto && typeof crypto.randomUUID === "function") return crypto.randomUUID();
    return "xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx".replace(/[xy]/g, (c) => {
      const r = (Math.random() * 16) | 0;
      return (c === "x" ? r : (r & 0x3) | 0x8).toString(16);
    });
  }

  function timeLabel() {
    return new Date().toLocaleTimeString([], {
      hour12: false,
      minute: "2-digit",
      second: "2-digit",
    });
  }

  function syncUrl() {
    const next = new URLSearchParams();
    next.set("mode", state.mode);
    if (state.chartTab !== "speed") next.set("chart", state.chartTab);
    if (state.filter !== "all") next.set("filter", state.filter);
    if (state.selectedTestId) next.set("test", state.selectedTestId);
    const qs = next.toString();
    const url = qs ? `${window.location.pathname}?${qs}` : window.location.pathname;
    window.history.replaceState(null, "", url);
  }

  function apiUrl(path) {
    return `${state.apiBase.trim().replace(/\/+$/, "")}${path}`;
  }

  function apiHeaders(json = false) {
    const h = {};
    if (json) h["Content-Type"] = "application/json";
    if (state.apiKey.trim()) h["X-API-Key"] = state.apiKey.trim();
    return h;
  }

  function showError(elId, message) {
    const el = $(elId);
    if (!message) {
      el.textContent = "";
      el.classList.add("hidden");
      return;
    }
    el.textContent = message;
    el.classList.remove("hidden");
  }

  // Demo seed data
  function buildSeries(profile, workersPeak) {
    const points = 12;
    const labels = [];
    const rps = [];
    const wait = [];
    const workers = [];
    const queue = [];

    for (let i = 0; i < points; i += 1) {
      labels.push(`${(i + 1) * 1}s`);
      const progress = i / (points - 1);
      const wave = progress < 0.2 ? 0.55 + progress * 2.2 : progress > 0.8 ? 0.72 : 1;
      const jitter = 0.92 + Math.random() * 0.16;
      rps.push(Math.round(profile.baseRps * wave * jitter));
      wait.push(Math.round(profile.waitMs * (0.9 + Math.random() * 0.25)));

      const active =
        progress < 0.15
          ? MIN_WORKERS
          : progress < 0.55
          ? workersPeak
          : progress < 0.85
          ? Math.max(MIN_WORKERS, Math.ceil(workersPeak * 0.6))
          : MIN_WORKERS;
      workers.push(active);
      queue.push(progress > 0.75 ? 0 : Math.max(0, Math.round((1 - progress) * workersPeak * 1.6)));
    }
    return { labels, rps, wait, workers, queue };
  }

  function seedDemoData() {
    const now = Date.now();
    const seeds = [
      {
        id: "demo-fast",
        name: "Fast server",
        target_url: SCENARIOS.fast.target_url,
        method: "GET",
        total_requests: 2500,
        concurrency: 40,
        timeout_seconds: 10,
        status: "COMPLETED",
        created_at: new Date(now - 1000 * 60 * 14).toISOString(),
        workersPeak: 4,
        profile: SCENARIOS.fast.profile,
        result: {
          total_requests_sent: 2500,
          successful_requests: 2495,
          failed_requests: 5,
          avg_latency_ms: 17.8,
          p50_latency_ms: 14.2,
          p95_latency_ms: 31.6,
          p99_latency_ms: 53.9,
          requests_per_second: 974.5,
          error_distribution: { timeout: 5 },
        },
      },
      {
        id: "demo-spike",
        name: "Big traffic spike",
        target_url: SCENARIOS.spike.target_url,
        method: "POST",
        total_requests: 15000,
        concurrency: 300,
        timeout_seconds: 15,
        status: "COMPLETED",
        created_at: new Date(now - 1000 * 60 * 8).toISOString(),
        workersPeak: 8,
        profile: SCENARIOS.spike.profile,
        result: {
          total_requests_sent: 15000,
          successful_requests: 14775,
          failed_requests: 225,
          avg_latency_ms: 63.4,
          p50_latency_ms: 48.1,
          p95_latency_ms: 136.5,
          p99_latency_ms: 264.8,
          requests_per_second: 1468.2,
          error_distribution: { timeout: 152, connection_error: 73 },
        },
      },
      {
        id: "demo-flaky",
        name: "Slow and flaky server",
        target_url: SCENARIOS.flaky.target_url,
        method: "GET",
        total_requests: 4000,
        concurrency: 80,
        timeout_seconds: 10,
        status: "COMPLETED",
        created_at: new Date(now - 1000 * 60 * 3).toISOString(),
        workersPeak: 6,
        profile: SCENARIOS.flaky.profile,
        result: {
          total_requests_sent: 4000,
          successful_requests: 3420,
          failed_requests: 580,
          avg_latency_ms: 91.6,
          p50_latency_ms: 54.0,
          p95_latency_ms: 184.2,
          p99_latency_ms: 389.4,
          requests_per_second: 518.6,
          error_distribution: { http_5xx: 472, timeout: 85, connection_error: 23 },
        },
      },
    ];

    state.tests = seeds.map(({ workersPeak, profile, result, ...rest }) => rest).reverse();
    state.results.clear();
    state.seriesByTest.clear();

    seeds.forEach((s) => {
      state.results.set(s.id, { test_id: s.id, ...s.result });
      state.seriesByTest.set(s.id, buildSeries(s.profile, s.workersPeak));
    });

    if (!state.tests.some((t) => t.id === state.selectedTestId)) {
      state.selectedTestId = state.tests[0].id;
    }
    state.queueDepth = 0;
    state.workers = MIN_WORKERS;
    state.runningCount = 0;
  }

  // Chart (straight lines, square marks, isolated points always visible)
  function initChart() {
    if (typeof window.Chart === "undefined") return;

    state.chart = new Chart($("mainChart"), {
      type: "line",
      data: {
        labels: [],
        datasets: [],
      },
      options: {
        responsive: true,
        maintainAspectRatio: false,
        animation: false,
        interaction: { mode: "index", intersect: false },
        plugins: {
          legend: {
            align: "start",
            labels: {
              color: "#64748b",
              boxWidth: 10,
              boxHeight: 10,
              usePointStyle: true,
              pointStyle: "rect",
              font: { family: "Inter", size: 12 },
            },
          },
          tooltip: {
            backgroundColor: "#0f172a",
            titleFont: { family: "Inter", size: 12 },
            bodyFont: { family: "Inter", size: 12 },
            cornerRadius: 4,
            padding: 10,
          },
        },
        scales: {
          x: {
            grid: { display: false },
            border: { color: "#e2e8f0" },
            ticks: {
              color: "#64748b",
              font: { family: "Inter", size: 11 },
              maxTicksLimit: 8,
            },
          },
          yLeft: {
            type: "linear",
            position: "left",
            beginAtZero: true,
            grid: { color: "#f1f5f9" },
            border: { display: false },
            ticks: { color: "#64748b", font: { family: "Inter", size: 11 } },
          },
          yRight: {
            type: "linear",
            position: "right",
            beginAtZero: true,
            grid: { display: false },
            border: { display: false },
            ticks: { color: "#64748b", font: { family: "Inter", size: 11 } },
          },
        },
      },
    });
  }

  function renderChart() {
    if (!state.chart) return;
    const test = state.tests.find((t) => t.id === state.selectedTestId) || null;
    const series = test ? state.seriesByTest.get(test.id) : null;

    $("chartTitle").textContent = test ? test.name : "No test selected";

    document.querySelectorAll("[data-chart]").forEach((btn) => {
      const active = btn.dataset.chart === state.chartTab;
      btn.classList.toggle("active", active);
      btn.setAttribute("aria-selected", String(active));
    });

    const c = state.chart;
    c.data.labels = series ? series.labels : [];

    if (state.chartTab === "speed") {
      c.data.datasets = [
        {
          label: "Speed (visits/sec)",
          data: series ? series.rps : [],
          yAxisID: "yLeft",
          borderColor: "#2563eb",
          backgroundColor: "#2563eb",
          borderWidth: 2,
          tension: 0,
          pointStyle: "rect",
          pointRadius: 3,
          pointHoverRadius: 5,
          fill: false,
        },
        {
          label: "Wait time (ms)",
          data: series ? series.wait : [],
          yAxisID: "yRight",
          borderColor: "#0f172a",
          backgroundColor: "#0f172a",
          borderWidth: 2,
          borderDash: [4, 4],
          tension: 0,
          pointStyle: "rect",
          pointRadius: 3,
          pointHoverRadius: 5,
          fill: false,
        },
      ];
      c.options.scales.yLeft.title = { display: true, text: "Visits/sec", color: "#64748b", font: { size: 11 } };
      c.options.scales.yRight.title = { display: true, text: "Wait time (ms)", color: "#64748b", font: { size: 11 } };
      c.options.scales.yLeft.suggestedMax = undefined;
    } else {
      c.data.datasets = [
        {
          label: "Workers",
          data: series ? series.workers : [],
          yAxisID: "yLeft",
          borderColor: "#2563eb",
          backgroundColor: "#2563eb",
          borderWidth: 2,
          tension: 0,
          pointStyle: "rect",
          pointRadius: 3,
          pointHoverRadius: 5,
          fill: false,
        },
        {
          label: "Waiting in queue",
          data: series ? series.queue : [],
          yAxisID: "yRight",
          borderColor: "#d97706",
          backgroundColor: "#d97706",
          borderWidth: 2,
          tension: 0,
          pointStyle: "rect",
          pointRadius: 3,
          pointHoverRadius: 5,
          fill: false,
        },
      ];
      c.options.scales.yLeft.title = { display: true, text: "Workers", color: "#64748b", font: { size: 11 } };
      c.options.scales.yRight.title = { display: true, text: "Queue", color: "#64748b", font: { size: 11 } };
      c.options.scales.yLeft.suggestedMax = MAX_WORKERS;
    }

    c.update("none");
  }

  function renderHeaderAndControls() {
    const modeBtn = $("modeToggleBtn");
    if (state.mode === "demo") {
      modeBtn.textContent = "Demo";
      modeBtn.className = "text-btn badge-demo";
      modeBtn.title = "Showing simulated data in your browser. Click to connect a live LoadForge server.";
      $("useDemoBtn").classList.add("hidden");
    } else {
      modeBtn.textContent = "Connection";
      modeBtn.className = "text-btn";
      modeBtn.title = `Connected to ${state.apiBase || window.location.origin}`;
      $("useDemoBtn").classList.remove("hidden");
    }

    document.querySelectorAll("[data-scenario]").forEach((btn) => {
      btn.classList.toggle("active", !state.customOpen && btn.dataset.scenario === state.scenario);
    });

    $("scenarioHint").textContent = state.customOpen
      ? "Enter a website URL, total visits, and people at once."
      : SCENARIOS[state.scenario].description;

    const selected = state.tests.find((t) => t.id === state.selectedTestId);
    const isSelectedRunning = selected && (selected.status === "RUNNING" || selected.status === "PENDING");
    const runBtn = $("runTestBtn");

    if (state.activeSim || (state.mode === "live" && isSelectedRunning)) {
      runBtn.textContent = "Stop test";
      runBtn.classList.add("is-stop");
    } else {
      runBtn.textContent = "Run test";
      runBtn.classList.remove("is-stop");
    }
  }

  function renderSummaryAndPipeline() {
    const test = state.tests.find((t) => t.id === state.selectedTestId) || null;
    const result = test ? state.results.get(test.id) : null;

    if (!test) {
      $("pipeTestValue").textContent = "0 visits";
      $("pipeQueueValue").textContent = `${fmt(state.queueDepth)} waiting`;
      $("pipeWorkersValue").textContent = `${state.workers} active`;
      $("pipeServerValue").textContent = "No data";
      $("pipeServerValue").className = "pipe-value";

      $("metricSpeed").textContent = "0 /sec";
      $("metricWait").textContent = "0 ms";
      $("metricErrors").textContent = "0%";
      $("metricErrors").className = "summary-value";
      return;
    }

    const sent = result ? result.total_requests_sent : 0;
    const ok = result ? result.successful_requests : 0;
    const failed = result ? result.failed_requests : 0;
    const successRate = sent > 0 ? (ok / sent) * 100 : null;
    const errorRate = sent > 0 ? (failed / sent) * 100 : 0;

    $("pipeTestValue").textContent =
      test.status === "RUNNING" && sent > 0
        ? `${fmt(sent)} / ${fmt(test.total_requests)}`
        : `${fmt(test.total_requests)} visits`;

    $("pipeQueueValue").textContent = `${fmt(state.queueDepth)} waiting`;
    $("pipeWorkersValue").textContent = `${state.workers} active`;

    const serverEl = $("pipeServerValue");
    if (successRate === null) {
      serverEl.textContent = test.status === "RUNNING" ? "Testing" : "No data";
      serverEl.className = "pipe-value";
    } else {
      serverEl.textContent = `${fmtPct(successRate)} succeeded`;
      serverEl.className =
        errorRate >= 5 ? "pipe-value is-error" : errorRate >= 1 ? "pipe-value is-warning" : "pipe-value";
    }

    $("metricSpeed").textContent = `${fmt(result ? result.requests_per_second : 0)} /sec`;

    const waitMs = result ? result.avg_latency_ms || result.p50_latency_ms || 0 : 0;
    $("metricWait").textContent = `${Math.round(waitMs)} ms`;
    $("metricWaitWrap").title = result
      ? `Typical (p50): ${Math.round(result.p50_latency_ms)} ms, Slowest 5% (p95): ${Math.round(result.p95_latency_ms)} ms, Worst 1% (p99): ${Math.round(result.p99_latency_ms)} ms, Average: ${Math.round(result.avg_latency_ms)} ms`
      : "Response latency percentiles (p50, p95, p99)";

    const errEl = $("metricErrors");
    errEl.textContent = fmtPct(errorRate);
    errEl.className =
      errorRate >= 5 ? "summary-value is-error" : errorRate >= 1 ? "summary-value is-warning" : "summary-value";

    const errEntries = result
      ? Object.entries(result.error_distribution || {}).filter(([, count]) => count > 0)
      : [];
    $("metricErrorsWrap").title = errEntries.length
      ? errEntries.map(([k, v]) => `${k}: ${fmt(v)}`).join(", ")
      : "No errors recorded";
  }

  function statusBadgeHtml(status) {
    if (status === "RUNNING" || status === "PENDING") {
      return `<span class="status-badge status-running">Running</span>`;
    }
    if (status === "FAILED") {
      return `<span class="status-badge status-failed">Failed</span>`;
    }
    if (status === "CANCELLED") {
      return `<span class="status-badge status-stopped">Stopped</span>`;
    }
    return "";
  }

  function renderRuns() {
    document.querySelectorAll("[data-filter]").forEach((btn) => {
      btn.classList.toggle("active", btn.dataset.filter === state.filter);
    });

    const filtered = state.tests.filter((t) => {
      if (state.filter === "running") return t.status === "RUNNING" || t.status === "PENDING";
      if (state.filter === "failed") return t.status === "FAILED" || t.status === "CANCELLED";
      return true;
    });

    const body = $("runsBody");
    const empty = $("emptyRunsState");
    const moreWrap = $("showMoreWrap");

    if (!filtered.length) {
      body.innerHTML = "";
      empty.classList.remove("hidden");
      moreWrap.classList.add("hidden");
      $("emptyRunsText").textContent =
        state.filter === "all"
          ? "Run a test to measure speed, wait time, and auto-scaling."
          : `No ${state.filter} runs right now.`;
      $("emptyRunBtn").classList.toggle("hidden", state.filter !== "all");
      return;
    }

    empty.classList.add("hidden");
    const visible = state.showAll ? filtered : filtered.slice(0, PAGE_SIZE);

    body.innerHTML = visible
      .map((t) => {
        const res = state.results.get(t.id);
        const speed = res ? `${fmt(res.requests_per_second)} /sec` : "";
        const wait = res ? `${Math.round(res.avg_latency_ms || res.p50_latency_ms || 0)} ms` : "";
        const selected = t.id === state.selectedTestId ? "selected" : "";
        return `
          <div class="runs-row runs-row-data ${selected}" role="row" tabindex="0" data-id="${escapeHtml(t.id)}">
            <div class="run-name" role="cell">${escapeHtml(t.name)}</div>
            <div class="run-cell" role="cell">${fmt(t.total_requests)} visits</div>
            <div class="run-cell" role="cell">${escapeHtml(speed)}</div>
            <div class="run-cell" role="cell">${escapeHtml(wait)}</div>
            <div role="cell">${statusBadgeHtml(t.status)}</div>
            <div class="run-chevron" role="cell" aria-hidden="true">
              <svg width="14" height="14" viewBox="0 0 16 16" fill="none">
                <path d="M6 3l5 5-5 5" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"/>
              </svg>
            </div>
          </div>
        `;
      })
      .join("");

    if (filtered.length > PAGE_SIZE) {
      moreWrap.classList.remove("hidden");
      $("showMoreBtn").textContent = state.showAll ? "Show less" : "Show more";
    } else {
      moreWrap.classList.add("hidden");
    }
  }

  function renderAll() {
    $("skeletonView").classList.toggle("hidden", !state.loading);
    $("liveView").classList.toggle("hidden", state.loading);
    $("runsSection").classList.toggle("hidden", state.loading);

    renderHeaderAndControls();
    if (state.loading) return;

    renderSummaryAndPipeline();
    renderChart();
    renderRuns();
  }

  function fillCustomInputsFromScenario() {
    const s = SCENARIOS[state.scenario];
    $("customUrlInput").value = s.target_url;
    $("customVisitsInput").value = s.total_requests;
    $("customPeopleInput").value = s.concurrency;
    $("customMethodInput").value = s.method;
  }

  function buildPayload() {
    if (!state.customOpen) {
      const s = SCENARIOS[state.scenario];
      return {
        name: s.name,
        target_url: s.target_url,
        method: s.method,
        total_requests: s.total_requests,
        concurrency: s.concurrency,
        timeout_seconds: s.timeout_seconds,
      };
    }

    const url = $("customUrlInput").value.trim();
    const visits = Number($("customVisitsInput").value);
    const people = Number($("customPeopleInput").value);
    const method = $("customMethodInput").value;

    if (!url || !/^https?:\/\//i.test(url)) {
      throw new Error("Enter a valid http:// or https:// website URL.");
    }
    if (!Number.isFinite(visits) || visits < 1 || visits > 1000000) {
      throw new Error("Total visits must be between 1 and 1,000,000.");
    }
    if (!Number.isFinite(people) || people < 1 || people > 10000) {
      throw new Error("People at once must be between 1 and 10,000.");
    }

    let label = "Custom test";
    try {
      label = new URL(url).hostname;
    } catch {
      // Keep default label
    }

    return {
      name: label,
      target_url: url,
      method,
      total_requests: Math.round(visits),
      concurrency: Math.round(people),
      timeout_seconds: 10,
    };
  }

  // Demo simulation
  function stopSimulation() {
    if (state.simTimer) {
      clearInterval(state.simTimer);
      state.simTimer = null;
    }
    state.activeSim = null;
  }

  function startDemoTest(payload) {
    stopSimulation();
    showError("formError", "");

    const preset = Object.values(SCENARIOS).find((s) => s.name === payload.name);
    const isFlaky = /flaky/i.test(payload.target_url);
    const profile = preset
      ? preset.profile
      : isFlaky
      ? SCENARIOS.flaky.profile
      : {
          baseRps: Math.min(2200, Math.max(300, payload.concurrency * 9)),
          waitMs: Math.max(15, Math.round(payload.concurrency * 0.28)),
          p50: Math.max(12, Math.round(payload.concurrency * 0.22)),
          p95: Math.max(30, Math.round(payload.concurrency * 0.55)),
          p99: Math.max(60, Math.round(payload.concurrency * 1.1)),
          errorRate: payload.concurrency > 300 ? 0.03 : 0.008,
          errorTypes: ["timeout", "connection_error"],
        };

    const id = uuid();
    const batches = Math.min(MAX_WORKERS * 2, Math.max(4, Math.ceil(payload.concurrency / 22)));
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

    state.tests.unshift(test);
    state.selectedTestId = id;
    state.seriesByTest.set(id, { labels: [], rps: [], wait: [], workers: [], queue: [] });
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
      error_distribution: {},
    });

    state.queueDepth = batches;
    state.workers = MIN_WORKERS;
    state.activeSim = {
      id,
      tick: 0,
      totalTicks: 16,
      remainingBatches: batches,
      cooldown: 0,
      sent: 0,
      ok: 0,
      fail: 0,
      errors: {},
      sumRps: 0,
      profile,
      targetRequests: payload.total_requests,
    };

    syncUrl();
    renderAll();
    state.simTimer = setInterval(stepSimulation, 450);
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

    if (sim.remainingBatches > 0) {
      const drained = Math.max(1, Math.min(sim.remainingBatches, Math.ceil(state.workers / 2)));
      sim.remainingBatches -= drained;
    }
    state.queueDepth = sim.remainingBatches;

    const desired = Math.max(
      MIN_WORKERS,
      Math.min(MAX_WORKERS, Math.ceil(sim.remainingBatches / TASKS_PER_WORKER))
    );
    if (desired > state.workers) {
      state.workers = Math.min(MAX_WORKERS, state.workers + 2);
      sim.cooldown = 0;
    } else if (desired < state.workers) {
      if (sim.cooldown <= 0) {
        sim.cooldown = COOLDOWN_TICKS;
      } else {
        sim.cooldown -= 1;
        if (sim.cooldown === 0) state.workers = Math.max(desired, state.workers - 1);
      }
    }

    const factor = Math.min(1.5, Math.max(0.6, state.workers / 4));
    const ramp = progress < 0.2 ? 0.55 + progress * 2.2 : progress > 0.85 ? 0.82 : 1;
    const rps = Math.round(sim.profile.baseRps * factor * ramp * (0.92 + Math.random() * 0.16));
    const wait = Math.round(sim.profile.waitMs * (0.9 + Math.random() * 0.24));

    const series = state.seriesByTest.get(sim.id);
    series.labels.push(timeLabel());
    series.rps.push(rps);
    series.wait.push(wait);
    series.workers.push(state.workers);
    series.queue.push(state.queueDepth);
    sim.sumRps += rps;

    const targetSoFar = Math.round(sim.targetRequests * progress);
    const delta = Math.max(0, targetSoFar - sim.sent);
    const fails = Math.min(
      delta,
      Math.round(delta * sim.profile.errorRate * (0.65 + Math.random() * 0.7))
    );
    const ok = delta - fails;

    sim.sent += delta;
    sim.ok += ok;
    sim.fail += fails;
    if (fails > 0) {
      const errKey = sim.profile.errorTypes[Math.floor(Math.random() * sim.profile.errorTypes.length)];
      sim.errors[errKey] = (sim.errors[errKey] || 0) + fails;
    }

    const res = state.results.get(sim.id);
    res.total_requests_sent = sim.sent;
    res.successful_requests = sim.ok;
    res.failed_requests = sim.fail;
    res.avg_latency_ms = wait;
    res.p50_latency_ms = Math.round(sim.profile.p50 * (0.92 + Math.random() * 0.16));
    res.p95_latency_ms = Math.round(sim.profile.p95 * (0.9 + Math.random() * 0.2));
    res.p99_latency_ms = Math.max(res.p99_latency_ms, Math.round(sim.profile.p99 * (0.9 + Math.random() * 0.2)));
    res.requests_per_second = +(sim.sumRps / sim.tick).toFixed(1);
    res.error_distribution = { ...sim.errors };

    if (sim.tick >= sim.totalTicks) {
      test.status = "COMPLETED";
      state.queueDepth = 0;
      state.workers = MIN_WORKERS;
      stopSimulation();
    }

    renderAll();
  }

  function stopDemoTest() {
    if (!state.activeSim) return;
    const test = state.tests.find((t) => t.id === state.activeSim.id);
    if (test) test.status = "CANCELLED";
    stopSimulation();
    state.queueDepth = 0;
    state.workers = MIN_WORKERS;
    renderAll();
  }

  // Live API integration
  async function probeBackend() {
    if (!state.apiBase) {
      const host = window.location.hostname;
      if (host.endsWith("github.io") || window.location.protocol === "file:") {
        return false;
      }
    }
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), 1500);
    try {
      const res = await fetch(apiUrl("/readyz"), { signal: controller.signal });
      return res.ok;
    } catch {
      return false;
    } finally {
      clearTimeout(timer);
    }
  }

  async function refreshLive() {
    try {
      const [statsRes, testsRes] = await Promise.all([
        fetch(apiUrl("/api/v1/stats"), { headers: apiHeaders() }),
        fetch(apiUrl("/api/v1/tests?limit=50"), { headers: apiHeaders() }),
      ]);

      if (statsRes.status === 401 || testsRes.status === 401) {
        showError("connectionError", "API key required. Enter a valid key and click Connect.");
        $("connectionBar").classList.remove("hidden");
        state.loading = false;
        renderAll();
        return;
      }

      if (statsRes.ok) {
        const s = await statsRes.json();
        state.queueDepth = s.queue_depth || 0;
        state.runningCount = s.running_tests || 0;
        state.workers = Math.max(
          MIN_WORKERS,
          Math.min(MAX_WORKERS, Math.ceil(state.queueDepth / TASKS_PER_WORKER))
        );
      }

      if (testsRes.ok) {
        state.tests = await testsRes.json();
        if (!state.tests.some((t) => t.id === state.selectedTestId)) {
          state.selectedTestId = state.tests.length ? state.tests[0].id : null;
        }
        await Promise.all(
          state.tests.slice(0, 12).map((t) => fetchLiveResult(t.id, t.id === state.selectedTestId))
        );
      }

      state.loading = false;
      renderAll();
    } catch (err) {
      state.loading = false;
      showError("formError", `Could not reach server: ${err.message}`);
      renderAll();
    }
  }

  async function fetchLiveResult(testId, updateSeries = false) {
    try {
      const res = await fetch(apiUrl(`/api/v1/tests/${testId}/results`), {
        headers: apiHeaders(),
      });
      if (!res.ok) return;
      const data = await res.json();
      state.results.set(testId, data);

      if (updateSeries && !state.seriesByTest.has(testId)) {
        state.seriesByTest.set(testId, {
          labels: ["Start", "p50", "p95", "p99", "End"],
          rps: [0, data.requests_per_second, data.requests_per_second, data.requests_per_second, 0],
          wait: [0, data.p50_latency_ms, data.p95_latency_ms, data.p99_latency_ms, 0],
          workers: [MIN_WORKERS, state.workers, state.workers, MIN_WORKERS, MIN_WORKERS],
          queue: [0, state.queueDepth, 0, 0, 0],
        });
      }
    } catch {
      // Test may still be running without aggregated results
    }
  }

  async function switchMode(mode) {
    stopSimulation();
    if (state.livePollTimer) {
      clearInterval(state.livePollTimer);
      state.livePollTimer = null;
    }

    state.mode = mode;
    showError("formError", "");
    showError("connectionError", "");
    syncUrl();

    if (mode === "live") {
      state.tests = [];
      state.results.clear();
      state.seriesByTest.clear();
      state.loading = true;
      renderAll();
      await refreshLive();
      state.livePollTimer = setInterval(refreshLive, 2500);
    } else {
      state.loading = false;
      seedDemoData();
      syncUrl();
      renderAll();
    }
  }

  async function handleRunOrStop() {
    if (state.activeSim) {
      stopDemoTest();
      return;
    }

    const selected = state.tests.find((t) => t.id === state.selectedTestId);
    if (state.mode === "live" && selected && (selected.status === "RUNNING" || selected.status === "PENDING")) {
      const res = await fetch(apiUrl(`/api/v1/tests/${selected.id}/cancel`), {
        method: "POST",
        headers: apiHeaders(),
      });
      if (res.ok) {
        await refreshLive();
      } else {
        showError("formError", `Could not stop test (HTTP ${res.status}).`);
      }
      return;
    }

    let payload;
    try {
      payload = buildPayload();
    } catch (err) {
      showError("formError", err.message);
      $("customPanel").classList.remove("hidden");
      state.customOpen = true;
      return;
    }

    showError("formError", "");
    if (state.mode === "demo") {
      startDemoTest(payload);
      return;
    }

    $("runTestBtn").disabled = true;
    try {
      const res = await fetch(apiUrl("/api/v1/tests"), {
        method: "POST",
        headers: apiHeaders(true),
        body: JSON.stringify(payload),
      });
      const data = await res.json();
      if (!res.ok) {
        showError("formError", data.detail || `Could not start test (HTTP ${res.status}).`);
        return;
      }
      state.selectedTestId = data.id;
      syncUrl();
      await refreshLive();
    } catch (err) {
      showError("formError", `Could not reach server: ${err.message}`);
    } finally {
      $("runTestBtn").disabled = false;
    }
  }

  // Events
  function wireEvents() {
    document.querySelectorAll("[data-scenario]").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.scenario = btn.dataset.scenario;
        state.customOpen = false;
        $("customPanel").classList.add("hidden");
        $("customToggleBtn").setAttribute("aria-expanded", "false");
        fillCustomInputsFromScenario();
        showError("formError", "");
        renderHeaderAndControls();
      });
    });

    $("customToggleBtn").addEventListener("click", () => {
      state.customOpen = !state.customOpen;
      $("customPanel").classList.toggle("hidden", !state.customOpen);
      $("customToggleBtn").setAttribute("aria-expanded", String(state.customOpen));
      if (state.customOpen) fillCustomInputsFromScenario();
      renderHeaderAndControls();
    });

    $("runTestBtn").addEventListener("click", handleRunOrStop);
    $("emptyRunBtn").addEventListener("click", handleRunOrStop);

    $("customForm").addEventListener("submit", (e) => {
      e.preventDefault();
      handleRunOrStop();
    });

    document.querySelectorAll("[data-chart]").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.chartTab = btn.dataset.chart;
        syncUrl();
        renderChart();
      });
    });

    document.querySelectorAll("[data-filter]").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.filter = btn.dataset.filter;
        state.showAll = false;
        syncUrl();
        renderRuns();
      });
    });

    $("runsBody").addEventListener("click", async (e) => {
      const row = e.target.closest("[data-id]");
      if (!row) return;
      state.selectedTestId = row.dataset.id;
      syncUrl();
      if (state.mode === "live") await fetchLiveResult(state.selectedTestId, true);
      renderAll();
    });

    $("runsBody").addEventListener("keydown", (e) => {
      if (e.key !== "Enter" && e.key !== " ") return;
      const row = e.target.closest("[data-id]");
      if (!row) return;
      e.preventDefault();
      row.click();
    });

    $("showMoreBtn").addEventListener("click", () => {
      state.showAll = !state.showAll;
      renderRuns();
    });

    $("howItWorksBtn").addEventListener("click", () => {
      const panel = $("howItWorksPanel");
      const open = panel.classList.contains("hidden");
      panel.classList.toggle("hidden", !open);
      $("howItWorksBtn").setAttribute("aria-expanded", String(open));
      if (open) {
        $("connectionBar").classList.add("hidden");
        $("modeToggleBtn").setAttribute("aria-expanded", "false");
      }
    });

    $("modeToggleBtn").addEventListener("click", () => {
      const bar = $("connectionBar");
      const open = bar.classList.contains("hidden");
      bar.classList.toggle("hidden", !open);
      $("modeToggleBtn").setAttribute("aria-expanded", String(open));
      if (open) {
        $("howItWorksPanel").classList.add("hidden");
        $("howItWorksBtn").setAttribute("aria-expanded", "false");
      }
      showError("connectionError", "");
    });

    $("connectionForm").addEventListener("submit", async (e) => {
      e.preventDefault();
      state.apiBase = $("serverUrlInput").value.trim();
      state.apiKey = $("apiKeyInput").value.trim();
      sessionStorage.setItem("loadforge_api_base", state.apiBase);
      sessionStorage.setItem("loadforge_api_key", state.apiKey);
      showError("connectionError", "");

      const ok = await probeBackend();
      if (!ok) {
        showError("connectionError", "Could not reach a LoadForge server at that URL.");
        return;
      }
      $("connectionBar").classList.add("hidden");
      $("modeToggleBtn").setAttribute("aria-expanded", "false");
      await switchMode("live");
    });

    $("useDemoBtn").addEventListener("click", async () => {
      $("connectionBar").classList.add("hidden");
      $("modeToggleBtn").setAttribute("aria-expanded", "false");
      await switchMode("demo");
    });
  }

  async function boot() {
    $("serverUrlInput").value = state.apiBase;
    $("apiKeyInput").value = state.apiKey;
    fillCustomInputsFromScenario();
    initChart();
    wireEvents();

    if (params.get("mode") === "demo") {
      await switchMode("demo");
      return;
    }

    const reachable = await probeBackend();
    await switchMode(reachable ? "live" : "demo");
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", boot);
  } else {
    boot();
  }
})();
