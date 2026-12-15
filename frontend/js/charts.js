const MAX_LIVE_POINTS = 30;

function formatTimeLabel(isoString) {
  const d = new Date(isoString);
  if (Number.isNaN(d.getTime())) return "--:--";
  return d.toLocaleTimeString([], { hour12: false, hour: "2-digit", minute: "2-digit", second: "2-digit" });
}

export class TelemetryCharts {
  constructor(latencyCanvasId, throughputCanvasId) {
    this.latencyCtx = document.getElementById(latencyCanvasId).getContext("2d");
    this.throughputCtx = document.getElementById(throughputCanvasId).getContext("2d");
    this.latencyChart = null;
    this.throughputChart = null;
    this._init();
  }

  _init() {
    const commonGrid = { color: "rgba(51, 65, 85, 0.35)" };
    const commonTicks = { color: "#94a3b8", font: { size: 11 } };

    this.latencyChart = new window.Chart(this.latencyCtx, {
      type: "line",
      data: {
        labels: [],
        datasets: [
          {
            label: "p50 (ms)",
            data: [],
            borderColor: "#38bdf8",
            backgroundColor: "rgba(56, 189, 248, 0.12)",
            borderWidth: 2,
            tension: 0.3,
            pointRadius: 2.5,
          },
          {
            label: "p95 (ms)",
            data: [],
            borderColor: "#f59e0b",
            backgroundColor: "rgba(245, 158, 11, 0.1)",
            borderWidth: 2,
            tension: 0.3,
            pointRadius: 2.5,
          },
          {
            label: "p99 (ms)",
            data: [],
            borderColor: "#f43f5e",
            backgroundColor: "rgba(244, 63, 94, 0.1)",
            borderWidth: 2,
            tension: 0.3,
            pointRadius: 2.5,
          },
        ],
      },
      options: {
        responsive: true,
        maintainAspectRatio: false,
        interaction: { mode: "index", intersect: false },
        animation: { duration: 250 },
        plugins: {
          legend: { labels: { color: "#cbd5e1", boxWidth: 12, font: { size: 11 } } },
        },
        scales: {
          x: { grid: commonGrid, ticks: commonTicks },
          y: {
            beginAtZero: true,
            grid: commonGrid,
            ticks: { ...commonTicks, callback: (v) => `${v}ms` },
          },
        },
      },
    });

    this.throughputChart = new window.Chart(this.throughputCtx, {
      type: "bar",
      data: {
        labels: [],
        datasets: [
          {
            label: "OK / 2xx-4xx",
            data: [],
            backgroundColor: "rgba(16, 185, 129, 0.72)",
            borderRadius: 4,
            stack: "req",
          },
          {
            label: "5xx Errors",
            data: [],
            backgroundColor: "rgba(244, 63, 94, 0.85)",
            borderRadius: 4,
            stack: "req",
          },
        ],
      },
      options: {
        responsive: true,
        maintainAspectRatio: false,
        interaction: { mode: "index", intersect: false },
        animation: { duration: 250 },
        plugins: {
          legend: { labels: { color: "#cbd5e1", boxWidth: 12, font: { size: 11 } } },
        },
        scales: {
          x: { stacked: true, grid: commonGrid, ticks: commonTicks },
          y: { stacked: true, beginAtZero: true, grid: commonGrid, ticks: commonTicks },
        },
      },
    });
  }

  setSeries(series) {
    const sliced = (series || []).slice(-MAX_LIVE_POINTS);
    const labels = sliced.map((b) => formatTimeLabel(b.bucket_start));

    this.latencyChart.data.labels = [...labels];
    this.latencyChart.data.datasets[0].data = sliced.map((b) => b.p50_ms);
    this.latencyChart.data.datasets[1].data = sliced.map((b) => b.p95_ms);
    this.latencyChart.data.datasets[2].data = sliced.map((b) => b.p99_ms);
    this.latencyChart.update("none");

    this.throughputChart.data.labels = [...labels];
    this.throughputChart.data.datasets[0].data = sliced.map((b) => Math.max(b.requests - b.errors, 0));
    this.throughputChart.data.datasets[1].data = sliced.map((b) => b.errors);
    this.throughputChart.update("none");
  }

  appendLiveBatch(batch, timestampIso) {
    const label = formatTimeLabel(timestampIso);

    this.latencyChart.data.labels.push(label);
    this.latencyChart.data.datasets[0].data.push(batch.p50_ms);
    this.latencyChart.data.datasets[1].data.push(batch.p95_ms);
    this.latencyChart.data.datasets[2].data.push(batch.p99_ms);

    this.throughputChart.data.labels.push(label);
    this.throughputChart.data.datasets[0].data.push(Math.max(batch.requests - batch.errors, 0));
    this.throughputChart.data.datasets[1].data.push(batch.errors);

    while (this.latencyChart.data.labels.length > MAX_LIVE_POINTS) {
      this.latencyChart.data.labels.shift();
      this.latencyChart.data.datasets.forEach((ds) => ds.data.shift());
    }
    while (this.throughputChart.data.labels.length > MAX_LIVE_POINTS) {
      this.throughputChart.data.labels.shift();
      this.throughputChart.data.datasets.forEach((ds) => ds.data.shift());
    }

    this.latencyChart.update();
    this.throughputChart.update();
  }
}