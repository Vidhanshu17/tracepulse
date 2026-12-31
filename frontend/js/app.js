import { api, getToken, setToken, setUnauthorizedHandler } from "./api.js";
import { TelemetryCharts } from "./charts.js";
import { API_BASE_URL } from "./config.js";
import { TelemetrySocket } from "./ws.js";

const state = {
  user: null,
  projects: [],
  activeProjectId: null,
  activeTab: "overview",
  window: "15m",
  authMode: "login",
  liveEvents: [],
  logs: {
    items: [],
    nextCursor: null,
    hasMore: false,
    incidentId: "",
  },
  incidents: {
    status: "all",
    sort: "last_seen",
  },
  revealedApiKey: null,
  revealedWebhookSecret: null,
};

let charts = null;
let socket = null;
let metricsRefreshTimer = null;

function $(id) {
  return document.getElementById(id);
}

function escapeHtml(val) {
  return String(val ?? "")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;")
    .replaceAll("'", "&#39;");
}

function formatDateTime(iso) {
  if (!iso) return "-";
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return iso;
  return d.toLocaleString([], {
    month: "short",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
    hour12: false,
  });
}

function statusBadge(code) {
  const n = Number(code);
  if (n >= 500) return `<span class="px-2 py-0.5 rounded text-xs font-mono-code bg-rose-500/20 text-rose-300 border border-rose-500/30">${n}</span>`;
  if (n >= 400) return `<span class="px-2 py-0.5 rounded text-xs font-mono-code bg-amber-500/20 text-amber-300 border border-amber-500/30">${n}</span>`;
  return `<span class="px-2 py-0.5 rounded text-xs font-mono-code bg-emerald-500/20 text-emerald-300 border border-emerald-500/30">${n}</span>`;
}

function levelBadge(level) {
  const lv = String(level || "INFO").toUpperCase();
  const map = {
    CRITICAL: "bg-rose-600/30 text-rose-200 border-rose-500/40",
    ERROR: "bg-rose-500/20 text-rose-300 border-rose-500/30",
    WARN: "bg-amber-500/20 text-amber-300 border-amber-500/30",
    INFO: "bg-sky-500/20 text-sky-300 border-sky-500/30",
    DEBUG: "bg-slate-600/30 text-slate-300 border-slate-500/30",
  };
  return `<span class="px-2 py-0.5 rounded text-[11px] font-mono-code border ${map[lv] || map.INFO}">${escapeHtml(lv)}</span>`;
}

function incidentStatusBadge(status) {
  const map = {
    open: "bg-rose-500/20 text-rose-300 border-rose-500/40",
    resolved: "bg-emerald-500/20 text-emerald-300 border-emerald-500/40",
    ignored: "bg-slate-600/30 text-slate-300 border-slate-500/40",
  };
  return `<span class="px-2 py-0.5 rounded-full text-xs font-medium border uppercase tracking-wide ${map[status] || map.open}">${escapeHtml(status)}</span>`;
}

function showToast(message, type = "info") {
  const container = $("toastContainer");
  const styles = {
    info: "bg-slate-900 border-sky-500/50 text-sky-100",
    success: "bg-slate-900 border-emerald-500/50 text-emerald-100",
    warn: "bg-slate-900 border-amber-500/50 text-amber-100",
    error: "bg-slate-900 border-rose-500/60 text-rose-100",
  };
  const el = document.createElement("div");
  el.className = `toast-enter px-4 py-3 rounded-lg border shadow-xl text-sm max-w-sm ${styles[type] || styles.info}`;
  el.textContent = message;
  container.appendChild(el);
  window.setTimeout(() => {
    el.style.opacity = "0";
    el.style.transition = "opacity 0.25s ease";
    window.setTimeout(() => el.remove(), 260);
  }, 4200);
}

function copyText(text, label = "Copied to clipboard") {
  navigator.clipboard.writeText(text).then(
    () => showToast(label, "success"),
    () => showToast("Clipboard copy blocked by browser", "warn")
  );
}

function getActiveProject() {
  return state.projects.find((p) => p.id === state.activeProjectId) || null;
}

// --- WebSocket Status & Live Frame Handler ---

function updateWsBadge(status) {
  const dot = $("wsDot");
  const label = $("wsLabel");
  const pill = $("wsPill");

  if (status === "connected") {
    dot.className = "w-2 h-2 rounded-full bg-emerald-400 ws-pulse";
    label.textContent = "WS Live";
    pill.className = "flex items-center gap-2 px-3 py-1 rounded-full text-xs font-medium bg-emerald-500/10 text-emerald-300 border border-emerald-500/30";
  } else if (status === "connecting" || status === "reconnecting") {
    dot.className = "w-2 h-2 rounded-full bg-amber-400 ws-pulse";
    label.textContent = status === "connecting" ? "WS Connecting" : "WS Reconnecting";
    pill.className = "flex items-center gap-2 px-3 py-1 rounded-full text-xs font-medium bg-amber-500/10 text-amber-300 border border-amber-500/30";
  } else {
    dot.className = "w-2 h-2 rounded-full bg-slate-500";
    label.textContent = "WS Offline";
    pill.className = "flex items-center gap-2 px-3 py-1 rounded-full text-xs font-medium bg-slate-800 text-slate-400 border border-slate-700";
  }
}

function handleWsMessage(frame) {
  if (frame.type === "telemetry_batch") {
    if (charts && frame.batch) {
      charts.appendLiveBatch(frame.batch, frame.timestamp);
    }

    if (Array.isArray(frame.recent_events) && frame.recent_events.length) {
      state.liveEvents = [...frame.recent_events.reverse(), ...state.liveEvents].slice(0, 40);
      renderLiveFeed();
    }

    // Debounce exact SQL KPI/incidents refresh so numbers stay 100% consistent with PostgreSQL
    if (metricsRefreshTimer) window.clearTimeout(metricsRefreshTimer);
    metricsRefreshTimer = window.setTimeout(() => {
      if (state.activeTab === "overview") loadMetrics();
      if (state.activeTab === "incidents") loadIncidents();
      if (state.activeTab === "logs" && !state.logs.nextCursor) loadLogs(false);
    }, 350);
  } else if (frame.type === "alert_triggered") {
    showToast(
      `ALERT FIRED: ${frame.rule_name} (${frame.metric} = ${frame.triggered_value} >= ${frame.threshold})`,
      "error"
    );
    if (state.activeTab === "alerts") {
      loadAlertsAndDeliveries();
    }
  }
}

// --- Auth Flow ---

function showAuthModal(show) {
  $("authOverlay").classList.toggle("hidden", !show);
  $("appShell").classList.toggle("hidden", show);
}

function switchAuthMode(mode) {
  state.authMode = mode;
  const isRegister = mode === "register";
  $("fullNameGroup").classList.toggle("hidden", !isRegister);
  $("authSubmitBtn").textContent = isRegister ? "Create Account" : "Sign In";
  $("authTabLogin").className = !isRegister
    ? "flex-1 py-2 text-sm font-medium rounded-md bg-indigo-600 text-white"
    : "flex-1 py-2 text-sm font-medium rounded-md text-slate-400 hover:text-white";
  $("authTabRegister").className = isRegister
    ? "flex-1 py-2 text-sm font-medium rounded-md bg-indigo-600 text-white"
    : "flex-1 py-2 text-sm font-medium rounded-md text-slate-400 hover:text-white";
  $("authError").classList.add("hidden");
}

async function completeAuth(authResp) {
  setToken(authResp.access_token);
  state.user = authResp.user;
  $("userEmailBadge").textContent = state.user.email;
  showAuthModal(false);
  await loadProjects();
}

function logout() {
  if (socket) socket.disconnect();
  setToken(null);
  state.user = null;
  state.projects = [];
  state.activeProjectId = null;
  state.liveEvents = [];
  showAuthModal(true);
}

// --- Projects ---

async function loadProjects(preferredId = null) {
  const projects = await api.listProjects();
  state.projects = projects;

  const select = $("projectSelect");
  if (!projects.length) {
    select.innerHTML = `<option value="">No projects yet</option>`;
    state.activeProjectId = null;
    if (socket) socket.disconnect();
    $("noProjectBanner").classList.remove("hidden");
    return;
  }

  $("noProjectBanner").classList.add("hidden");
  select.innerHTML = projects
    .map(
      (p) =>
        `<option value="${escapeHtml(p.id)}">${escapeHtml(p.name)} (${p.open_incidents_count} open)</option>`
    )
    .join("");

  const saved = preferredId || localStorage.getItem("tp_active_project_id");
  const match = projects.find((p) => p.id === saved) || projects[0];
  await selectProject(match.id);
}

async function selectProject(projectId) {
  state.activeProjectId = projectId;
  state.liveEvents = [];
  state.revealedApiKey = null;
  state.revealedWebhookSecret = null;
  state.logs.incidentId = "";
  localStorage.setItem("tp_active_project_id", projectId);
  $("projectSelect").value = projectId;

  renderLiveFeed();
  renderIntegrationPanel();

  if (socket) {
    socket.connect(projectId, getToken());
  }

  await refreshActiveTab();
}

// --- Tabs ---

async function switchTab(tab) {
  state.activeTab = tab;
  document.querySelectorAll("[data-tab-btn]").forEach((btn) => {
    const active = btn.dataset.tabBtn === tab;
    btn.className = active
      ? "px-4 py-2 text-sm font-medium rounded-lg bg-indigo-600/20 text-indigo-300 border border-indigo-500/40"
      : "px-4 py-2 text-sm font-medium rounded-lg text-slate-400 hover:text-slate-100 hover:bg-slate-800/70 border border-transparent";
  });

  ["overview", "logs", "incidents", "alerts"].forEach((name) => {
    $(`tab-${name}`).classList.toggle("hidden", name !== tab);
  });

  await refreshActiveTab();
}

async function refreshActiveTab() {
  if (!state.activeProjectId) return;
  if (state.activeTab === "overview") {
    await loadMetrics();
  } else if (state.activeTab === "logs") {
    await loadLogs(false);
  } else if (state.activeTab === "incidents") {
    await loadIncidents();
  } else if (state.activeTab === "alerts") {
    renderIntegrationPanel();
    await loadAlertsAndDeliveries();
  }
}

// --- Overview & Metrics ---

async function loadMetrics() {
  if (!state.activeProjectId) return;
  try {
    const data = await api.getMetrics(state.activeProjectId, state.window);
    const s = data.summary;

    $("kpiRpm").textContent = s.rpm.toFixed(1);
    $("kpiTotalReqs").textContent = `${s.total_requests.toLocaleString()} reqs in ${s.window}`;

    $("kpiErrRate").textContent = `${s.error_rate_pct.toFixed(2)}%`;
    $("kpiErrRate").className =
      s.error_rate_pct >= 5
        ? "text-2xl font-bold text-rose-400 font-mono-code"
        : "text-2xl font-bold text-emerald-400 font-mono-code";
    $("kpiErrCount").textContent = `${s.error_count.toLocaleString()} 5xx responses`;

    $("kpiP95").textContent = `${s.p95_ms.toFixed(0)} ms`;
    $("kpiP50P99").textContent = `p50 ${s.p50_ms.toFixed(0)}ms · p99 ${s.p99_ms.toFixed(0)}ms`;

    $("kpiOpenIncidents").textContent = s.open_incidents;
    $("kpiOpenIncidents").className =
      s.open_incidents > 0
        ? "text-2xl font-bold text-rose-400 font-mono-code"
        : "text-2xl font-bold text-slate-100 font-mono-code";

    if (charts) {
      charts.setSeries(data.series);
    }

    const tbody = $("slowestEndpointsBody");
    if (!data.slowest_endpoints.length) {
      tbody.innerHTML = `<tr><td colspan="5" class="py-6 text-center text-slate-500 text-sm">No traffic recorded in the last ${escapeHtml(state.window)}. Use the Simulator bar above to stream events.</td></tr>`;
    } else {
      tbody.innerHTML = data.slowest_endpoints
        .map(
          (ep) => `
        <tr class="border-b border-slate-800/80 hover:bg-slate-800/40">
          <td class="py-2.5 pr-3">
            <span class="px-1.5 py-0.5 rounded text-[11px] font-mono-code bg-slate-800 text-indigo-300 mr-1.5">${escapeHtml(ep.method)}</span>
            <span class="font-mono-code text-xs text-slate-200">${escapeHtml(ep.endpoint)}</span>
          </td>
          <td class="py-2.5 px-2 text-xs text-slate-400">${escapeHtml(ep.service_name)}</td>
          <td class="py-2.5 px-2 text-right font-mono-code text-xs text-slate-300">${ep.requests}</td>
          <td class="py-2.5 px-2 text-right font-mono-code text-xs ${ep.error_count > 0 ? "text-rose-400" : "text-slate-400"}">${ep.error_count}</td>
          <td class="py-2.5 pl-2 text-right font-mono-code text-xs font-semibold text-amber-300">${ep.p95_ms.toFixed(1)} ms</td>
        </tr>`
        )
        .join("");
    }
  } catch (err) {
    showToast(`Failed loading metrics: ${err.message}`, "error");
  }
}

function renderLiveFeed() {
  const container = $("liveEventFeed");
  if (!state.liveEvents.length) {
    container.innerHTML = `<div class="py-8 text-center text-slate-500 text-xs">Waiting for real-time Redis Pub/Sub frames... Click a Simulator button above.</div>`;
    return;
  }

  container.innerHTML = state.liveEvents
    .map(
      (ev) => `
    <div class="flex items-center justify-between gap-2 px-3 py-2 rounded-md bg-slate-900/70 border border-slate-800/90 text-xs">
      <div class="flex items-center gap-2 min-w-0">
        ${statusBadge(ev.status_code)}
        <span class="font-mono-code text-indigo-300 shrink-0">${escapeHtml(ev.method)}</span>
        <span class="font-mono-code text-slate-200 truncate">${escapeHtml(ev.endpoint)}</span>
        <span class="text-slate-500 truncate hidden sm:inline">${escapeHtml(ev.error_type || ev.message || "")}</span>
      </div>
      <div class="flex items-center gap-3 shrink-0 font-mono-code text-[11px]">
        <span class="text-slate-400">${escapeHtml(ev.service_name)}</span>
        <span class="${ev.latency_ms >= 500 ? "text-amber-300" : "text-slate-300"}">${Number(ev.latency_ms).toFixed(0)}ms</span>
      </div>
    </div>`
    )
    .join("");
}

// --- Simulator ---

async function triggerSimulation(mode) {
  if (!state.activeProjectId) return;
  const btns = document.querySelectorAll("[data-sim-mode]");
  btns.forEach((b) => (b.disabled = true));

  try {
    const count = mode === "outage" ? 25 : 25;
    const res = await api.simulate(state.activeProjectId, mode, count);
    if (mode === "rate_limit") {
      showToast(
        `Lua Rate Limiter: sent ${res.sent} | accepted ${res.accepted} | blocked (429): ${res.rate_limited} | Retry-After: ${res.retry_after_sec}s`,
        res.rate_limited > 0 ? "warn" : "info"
      );
    } else if (res.rate_limited > 0) {
      showToast(
        `429 Rate limit reached (${res.rate_limit_limit}/min). Retry in ${res.retry_after_sec}s.`,
        "warn"
      );
    } else {
      showToast(
        `Queued ${res.accepted} ${mode} events to Redis Stream (remaining quota: ${res.rate_limit_remaining})`,
        mode === "outage" ? "warn" : "success"
      );
    }
  } catch (err) {
    showToast(`Simulator failed: ${err.message}`, "error");
  } finally {
    btns.forEach((b) => (b.disabled = false));
  }
}

// --- Log Explorer ---

async function loadLogs(append = false) {
  if (!state.activeProjectId) return;
  try {
    const params = {
      q: $("logSearchInput").value.trim(),
      level: $("logLevelFilter").value,
      status_class: $("logStatusFilter").value,
      service_name: $("logServiceFilter").value,
      incident_id: state.logs.incidentId,
      limit: 50,
    };
    if (append && state.logs.nextCursor) {
      params.cursor = state.logs.nextCursor;
    }

    const res = await api.searchLogs(state.activeProjectId, params);
    state.logs.items = append ? [...state.logs.items, ...res.items] : res.items;
    state.logs.nextCursor = res.next_cursor;
    state.logs.hasMore = res.has_more;

    $("logQueryBadge").textContent = `PostgreSQL GIN query: ${res.query_time_ms.toFixed(2)} ms · ${res.total_project_logs.toLocaleString()} indexed logs`;
    $("incidentFilterChip").classList.toggle("hidden", !state.logs.incidentId);

    // Populate services dropdown while preserving selection
    const currentSvc = $("logServiceFilter").value;
    $("logServiceFilter").innerHTML =
      `<option value="">All Services</option>` +
      res.available_services
        .map(
          (svc) =>
            `<option value="${escapeHtml(svc)}" ${svc === currentSvc ? "selected" : ""}>${escapeHtml(svc)}</option>`
        )
        .join("");

    renderLogsTable();
    $("loadMoreLogsBtn").classList.toggle("hidden", !state.logs.hasMore);
  } catch (err) {
    showToast(`Log query failed: ${err.message}`, "error");
  }
}

function renderLogsTable() {
  const tbody = $("logsTableBody");
  if (!state.logs.items.length) {
    tbody.innerHTML = `<tr><td colspan="6" class="py-10 text-center text-slate-500 text-sm">No matching logs found.</td></tr>`;
    return;
  }

  tbody.innerHTML = state.logs.items
    .map((item, idx) => {
      const detailId = `log-detail-${item.id}-${idx}`;
      return `
      <tr class="border-b border-slate-800/80 hover:bg-slate-800/40 cursor-pointer" data-toggle-detail="${detailId}">
        <td class="py-2.5 pl-3 pr-2 font-mono-code text-xs text-slate-400 whitespace-nowrap">${escapeHtml(formatDateTime(item.created_at))}</td>
        <td class="py-2.5 px-2 whitespace-nowrap">${levelBadge(item.level)}</td>
        <td class="py-2.5 px-2 whitespace-nowrap">${statusBadge(item.status_code)}</td>
        <td class="py-2.5 px-2 font-mono-code text-xs text-slate-200 whitespace-nowrap">
          <span class="text-indigo-300 mr-1">${escapeHtml(item.method)}</span>${escapeHtml(item.endpoint)}
        </td>
        <td class="py-2.5 px-2 text-xs text-slate-300 max-w-md truncate">
          ${item.error_type ? `<span class="text-rose-300 font-semibold mr-1.5">${escapeHtml(item.error_type)}:</span>` : ""}
          ${escapeHtml(item.message || "-")}
        </td>
        <td class="py-2.5 pl-2 pr-3 text-right font-mono-code text-xs text-slate-300 whitespace-nowrap">${item.latency_ms.toFixed(1)} ms</td>
      </tr>
      <tr id="${detailId}" class="hidden bg-slate-950/80 border-b border-slate-800">
        <td colspan="6" class="p-4">
          <div class="grid grid-cols-1 lg:grid-cols-2 gap-4 text-xs">
            <div>
              <div class="text-slate-400 mb-1 font-semibold">Event Message & Metadata</div>
              <div class="p-3 rounded bg-slate-900 border border-slate-800 font-mono-code text-slate-200 whitespace-pre-wrap break-all mb-2">${escapeHtml(item.message || "(empty)")}</div>
              <pre class="p-3 rounded bg-slate-900 border border-slate-800 font-mono-code text-slate-300 overflow-x-auto">${escapeHtml(JSON.stringify({ id: item.id, service: item.service_name, env: item.environment, incident_id: item.incident_id, rank: item.rank, metadata: item.metadata }, null, 2))}</pre>
            </div>
            <div>
              <div class="text-slate-400 mb-1 font-semibold">Stack Trace</div>
              <pre class="p-3 rounded bg-slate-900 border border-slate-800 font-mono-code text-rose-200/90 overflow-x-auto whitespace-pre-wrap min-h-[110px]">${escapeHtml(item.stack_trace || "No stack trace attached to this event.")}</pre>
            </div>
          </div>
        </td>
      </tr>`;
    })
    .join("");
}

// --- Incidents ---

async function loadIncidents() {
  if (!state.activeProjectId) return;
  try {
    const items = await api.listIncidents(
      state.activeProjectId,
      state.incidents.status,
      state.incidents.sort
    );
    const list = $("incidentsList");
    if (!items.length) {
      list.innerHTML = `<div class="p-10 text-center text-slate-500 text-sm bg-slate-900/50 rounded-xl border border-slate-800">No incidents match this filter. Trigger an Outage Burst on Overview to see automatic stack-trace deduplication.</div>`;
      return;
    }

    list.innerHTML = items
      .map(
        (inc) => `
      <div class="p-4 rounded-xl bg-slate-900/70 border border-slate-800 hover:border-slate-700 transition">
        <div class="flex flex-wrap items-start justify-between gap-3">
          <div class="min-w-0 flex-1">
            <div class="flex flex-wrap items-center gap-2 mb-1.5">
              ${incidentStatusBadge(inc.status)}
              <span class="px-2 py-0.5 rounded bg-indigo-500/20 text-indigo-300 border border-indigo-500/30 font-mono-code text-xs font-semibold">${inc.occurrence_count.toLocaleString()} events</span>
              <span class="font-mono-code text-xs text-slate-400">${escapeHtml(inc.endpoint)}</span>
              ${inc.latest_service_name ? `<span class="text-xs text-slate-500">· ${escapeHtml(inc.latest_service_name)}</span>` : ""}
            </div>
            <h4 class="text-sm font-semibold text-slate-100 break-words">${escapeHtml(inc.title)}</h4>
            <div class="text-xs text-slate-400 mt-1 flex flex-wrap gap-x-4 gap-y-1">
              <span>First seen: ${escapeHtml(formatDateTime(inc.first_seen_at))}</span>
              <span>Last seen: ${escapeHtml(formatDateTime(inc.last_seen_at))}</span>
              <span class="font-mono-code text-slate-500">fp: ${escapeHtml(inc.fingerprint.slice(0, 12))}</span>
            </div>
          </div>

          <div class="flex items-center gap-2 shrink-0">
            <button data-view-inc-logs="${escapeHtml(inc.id)}" class="px-2.5 py-1.5 rounded-lg text-xs font-medium bg-slate-800 hover:bg-slate-700 text-slate-200 border border-slate-700">Logs</button>
            ${
              inc.status !== "resolved"
                ? `<button data-inc-action="resolved" data-inc-id="${escapeHtml(inc.id)}" class="px-2.5 py-1.5 rounded-lg text-xs font-medium bg-emerald-600/20 hover:bg-emerald-600/30 text-emerald-300 border border-emerald-500/40">Resolve</button>`
                : `<button data-inc-action="open" data-inc-id="${escapeHtml(inc.id)}" class="px-2.5 py-1.5 rounded-lg text-xs font-medium bg-rose-600/20 hover:bg-rose-600/30 text-rose-300 border border-rose-500/40">Reopen</button>`
            }
            ${
              inc.status !== "ignored"
                ? `<button data-inc-action="ignored" data-inc-id="${escapeHtml(inc.id)}" class="px-2.5 py-1.5 rounded-lg text-xs font-medium bg-slate-800 hover:bg-slate-700 text-slate-400 border border-slate-700">Ignore</button>`
                : ""
            }
          </div>
        </div>
        ${
          inc.latest_stack_trace
            ? `<details class="mt-3">
                 <summary class="text-xs text-indigo-400 hover:text-indigo-300 cursor-pointer select-none">Inspect latest stack trace</summary>
                 <pre class="mt-2 p-3 rounded-lg bg-slate-950 border border-slate-800 font-mono-code text-xs text-rose-200/90 overflow-x-auto whitespace-pre-wrap">${escapeHtml(inc.latest_stack_trace)}</pre>
               </details>`
            : ""
        }
      </div>`
      )
      .join("");
  } catch (err) {
    showToast(`Failed loading incidents: ${err.message}`, "error");
  }
}

// --- Alerts & API Key Integration ---

function renderIntegrationPanel() {
  const proj = getActiveProject();
  if (!proj) return;

  $("settingsKeyPrefix").textContent = `${proj.api_key_prefix}...`;
  $("settingsRateLimit").textContent = `${proj.rate_limit_rpm} events / min`;

  const banner = $("revealedKeyBanner");
  if (state.revealedApiKey) {
    banner.classList.remove("hidden");
    $("revealedKeyValue").textContent = state.revealedApiKey;
  } else {
    banner.classList.add("hidden");
  }

  const keyPlaceholder = state.revealedApiKey || `${proj.api_key_prefix}YOUR_FULL_KEY`;
  $("pythonSnippet").textContent = `import httpx

httpx.post(
    "${API_BASE_URL}/api/v1/ingest",
    headers={"X-API-Key": "${keyPlaceholder}"},
    json={
        "service_name": "${proj.slug}",
        "method": "POST",
        "endpoint": "/api/v1/checkout",
        "status_code": 500,
        "latency_ms": 842.5,
        "error_type": "PaymentGatewayTimeout",
        "message": "Upstream gateway timed out",
    },
    timeout=5.0,
)`;

  $("curlSnippet").textContent = `curl -X POST "${API_BASE_URL}/api/v1/ingest" \\
  -H "Content-Type: application/json" \\
  -H "X-API-Key: ${keyPlaceholder}" \\
  -d '{"service_name":"${proj.slug}","method":"GET","endpoint":"/api/v1/health","status_code":200,"latency_ms":24.3,"message":"ok"}'`;
}

async function loadAlertsAndDeliveries() {
  if (!state.activeProjectId) return;
  try {
    const [rules, deliveries] = await Promise.all([
      api.listAlerts(state.activeProjectId),
      api.listDeliveries(state.activeProjectId),
    ]);

    const secretBanner = $("revealedSecretBanner");
    if (state.revealedWebhookSecret) {
      secretBanner.classList.remove("hidden");
      $("revealedSecretValue").textContent = state.revealedWebhookSecret;
    } else {
      secretBanner.classList.add("hidden");
    }

    const rulesList = $("alertRulesList");
    if (!rules.length) {
      rulesList.innerHTML = `<div class="p-6 text-center text-slate-500 text-xs border border-dashed border-slate-800 rounded-lg">No alert rules configured yet.</div>`;
    } else {
      rulesList.innerHTML = rules
        .map(
          (r) => `
        <div class="p-3.5 rounded-lg bg-slate-950/70 border border-slate-800 flex flex-wrap items-center justify-between gap-3">
          <div class="min-w-0">
            <div class="flex items-center gap-2">
              <span class="w-2 h-2 rounded-full ${r.is_active ? "bg-emerald-400" : "bg-slate-600"}"></span>
              <span class="text-sm font-semibold text-slate-100">${escapeHtml(r.name)}</span>
              <span class="px-2 py-0.5 rounded bg-slate-800 font-mono-code text-[11px] text-indigo-300">${escapeHtml(r.metric)} &gt;= ${r.threshold}</span>
            </div>
            <div class="text-xs text-slate-400 mt-1 font-mono-code truncate max-w-xl">${escapeHtml(r.webhook_url)}</div>
            <div class="text-[11px] text-slate-500 mt-0.5">Window: ${r.window_seconds}s · Cooldown: ${r.cooldown_seconds}s · Secret: ${escapeHtml(r.webhook_secret_preview)}</div>
          </div>
          <div class="flex items-center gap-2">
            <button data-test-rule="${escapeHtml(r.id)}" class="px-2.5 py-1 rounded text-xs border border-indigo-500/40 bg-indigo-500/10 hover:bg-indigo-500/20 text-indigo-300 cursor-pointer disabled:opacity-50">Test</button>
            <button data-toggle-rule="${escapeHtml(r.id)}" data-active="${r.is_active}" class="px-2.5 py-1 rounded text-xs border border-slate-700 bg-slate-800 hover:bg-slate-700 text-slate-200">${r.is_active ? "Pause" : "Enable"}</button>
            <button data-delete-rule="${escapeHtml(r.id)}" class="px-2.5 py-1 rounded text-xs border border-rose-500/40 bg-rose-500/10 hover:bg-rose-500/20 text-rose-300">Delete</button>
          </div>
        </div>`
        )
        .join("");
    }

    const delBody = $("deliveriesTableBody");
    if (!deliveries.length) {
      delBody.innerHTML = `<tr><td colspan="5" class="py-6 text-center text-slate-500 text-xs">No alert webhooks fired yet.</td></tr>`;
    } else {
      delBody.innerHTML = deliveries
        .map(
          (d) => `
        <tr class="border-b border-slate-800/80 text-xs">
          <td class="py-2.5 pr-3 font-mono-code text-slate-400 whitespace-nowrap">${escapeHtml(formatDateTime(d.delivered_at))}</td>
          <td class="py-2.5 px-2 text-slate-200 font-medium">
            ${escapeHtml(d.rule_name)}
            ${d.payload && d.payload.is_test ? `<span class="ml-1.5 px-1.5 py-0.5 rounded text-[10px] font-mono-code bg-indigo-500/20 text-indigo-300 border border-indigo-500/30">TEST</span>` : ""}
          </td>
          <td class="py-2.5 px-2 font-mono-code text-amber-300">${d.triggered_value}</td>
          <td class="py-2.5 px-2">${d.http_status ? statusBadge(d.http_status) : `<span class="text-rose-400">ERR</span>`}</td>
          <td class="py-2.5 pl-2 text-slate-400 truncate max-w-xs">${escapeHtml(d.error_message || `Delivered (${d.attempt_count} attempt)`)}</td>
        </tr>`
        )
        .join("");
    }
  } catch (err) {
    showToast(`Failed loading alerts: ${err.message}`, "error");
  }
}

// --- Event Wiring & Boot ---

function bindEvents() {
  $("authTabLogin").addEventListener("click", () => switchAuthMode("login"));
  $("authTabRegister").addEventListener("click", () => switchAuthMode("register"));

  $("authForm").addEventListener("submit", async (e) => {
    e.preventDefault();
    const errEl = $("authError");
    errEl.classList.add("hidden");
    const email = $("authEmail").value.trim();
    const password = $("authPassword").value;
    const fullName = $("authFullName").value.trim();

    try {
      const resp =
        state.authMode === "register"
          ? await api.register(email, password, fullName || null)
          : await api.login(email, password);
      await completeAuth(resp);
    } catch (err) {
      errEl.textContent = err.message;
      errEl.classList.remove("hidden");
    }
  });

  $("demoLoginBtn").addEventListener("click", async () => {
    const btn = $("demoLoginBtn");
    btn.disabled = true;
    btn.textContent = "Loading Demo Workspace...";
    try {
      const resp = await api.demoLogin();
      await completeAuth(resp);
      showToast("Signed in to Demo Workspace. Click 'Trigger Outage Burst' to watch live telemetry!", "success");
    } catch (err) {
      $("authError").textContent = err.message;
      $("authError").classList.remove("hidden");
    } finally {
      btn.disabled = false;
      btn.textContent = "One-Click Demo Workspace (No Signup)";
    }
  });

  $("logoutBtn").addEventListener("click", logout);

  $("projectSelect").addEventListener("change", (e) => {
    if (e.target.value) selectProject(e.target.value);
  });

  $("windowSelect").addEventListener("change", (e) => {
    state.window = e.target.value;
    loadMetrics();
  });

  document.querySelectorAll("[data-tab-btn]").forEach((btn) => {
    btn.addEventListener("click", () => switchTab(btn.dataset.tabBtn));
  });

  document.querySelectorAll("[data-sim-mode]").forEach((btn) => {
    btn.addEventListener("click", () => triggerSimulation(btn.dataset.simMode));
  });

  // New Project Modal
  $("openNewProjectBtn").addEventListener("click", () => $("newProjectModal").classList.remove("hidden"));
  $("closeNewProjectBtn").addEventListener("click", () => $("newProjectModal").classList.add("hidden"));
  $("newProjectForm").addEventListener("submit", async (e) => {
    e.preventDefault();
    const name = $("newProjectName").value.trim();
    const rpm = Number($("newProjectRpm").value) || 300;
    try {
      const created = await api.createProject(name, rpm);
      $("newProjectModal").classList.add("hidden");
      $("newProjectForm").reset();
      await loadProjects(created.id);
      state.revealedApiKey = created.api_key;
      renderIntegrationPanel();
      showToast(`Project "${created.name}" created. Copy your one-time API key in Alerts & Integration.`, "success");
    } catch (err) {
      showToast(`Could not create project: ${err.message}`, "error");
    }
  });

  // Log Explorer Controls
  $("logSearchForm").addEventListener("submit", (e) => {
    e.preventDefault();
    loadLogs(false);
  });
  ["logLevelFilter", "logStatusFilter", "logServiceFilter"].forEach((id) => {
    $(id).addEventListener("change", () => loadLogs(false));
  });
  $("clearIncidentFilterBtn").addEventListener("click", () => {
    state.logs.incidentId = "";
    loadLogs(false);
  });
  $("loadMoreLogsBtn").addEventListener("click", () => loadLogs(true));
  $("logsTableBody").addEventListener("click", (e) => {
    const row = e.target.closest("[data-toggle-detail]");
    if (!row) return;
    const detail = $(row.dataset.toggleDetail);
    if (detail) detail.classList.toggle("hidden");
  });

  // Incident Controls
  document.querySelectorAll("[data-inc-status]").forEach((btn) => {
    btn.addEventListener("click", () => {
      state.incidents.status = btn.dataset.incStatus;
      document.querySelectorAll("[data-inc-status]").forEach((b) => {
        const active = b.dataset.incStatus === state.incidents.status;
        b.className = active
          ? "px-3 py-1.5 rounded-lg text-xs font-medium bg-indigo-600 text-white"
          : "px-3 py-1.5 rounded-lg text-xs font-medium bg-slate-800 text-slate-300 hover:bg-slate-700";
      });
      loadIncidents();
    });
  });

  $("incidentSortSelect").addEventListener("change", (e) => {
    state.incidents.sort = e.target.value;
    loadIncidents();
  });

  $("incidentsList").addEventListener("click", async (e) => {
    const logBtn = e.target.closest("[data-view-inc-logs]");
    if (logBtn) {
      state.logs.incidentId = logBtn.dataset.viewIncLogs;
      await switchTab("logs");
      return;
    }
    const actionBtn = e.target.closest("[data-inc-action]");
    if (!actionBtn) return;
    try {
      await api.updateIncident(actionBtn.dataset.incId, actionBtn.dataset.incAction);
      showToast(`Incident marked as ${actionBtn.dataset.incAction}`, "success");
      await loadIncidents();
    } catch (err) {
      showToast(`Failed updating incident: ${err.message}`, "error");
    }
  });

  // Alerts & Integration Controls
  $("alertRuleForm").addEventListener("submit", async (e) => {
    e.preventDefault();
    if (!state.activeProjectId) return;
    try {
      const created = await api.createAlert(state.activeProjectId, {
        name: $("alertName").value.trim(),
        metric: $("alertMetric").value,
        threshold: Number($("alertThreshold").value),
        window_seconds: Number($("alertWindow").value),
        cooldown_seconds: Number($("alertCooldown").value),
        webhook_url: $("alertWebhookUrl").value.trim(),
      });
      state.revealedWebhookSecret = created.webhook_secret;
      $("alertRuleForm").reset();
      showToast(`Alert rule "${created.name}" created.`, "success");
      await loadAlertsAndDeliveries();
    } catch (err) {
      showToast(`Failed creating alert rule: ${err.message}`, "error");
    }
  });

  $("alertRulesList").addEventListener("click", async (e) => {
    const testBtn = e.target.closest("[data-test-rule]");
    if (testBtn) {
      testBtn.disabled = true;
      testBtn.textContent = "Testing...";
      try {
        const res = await api.testAlert(testBtn.dataset.testRule);
        const ok = res.http_status && res.http_status >= 200 && res.http_status < 300;
        if (ok) {
          showToast(
            `Test webhook delivered (HTTP ${res.http_status}, ${res.attempt_count} attempt${res.attempt_count === 1 ? "" : "s"})`,
            "success"
          );
        } else {
          showToast(
            `Test webhook failed: ${res.error_message || `HTTP ${res.http_status}`}`,
            "error"
          );
        }
        await loadAlertsAndDeliveries();
      } catch (err) {
        showToast(`Test webhook request failed: ${err.message}`, "error");
        testBtn.disabled = false;
        testBtn.textContent = "Test";
      }
      return;
    }
    const toggleBtn = e.target.closest("[data-toggle-rule]");
    if (toggleBtn) {
      try {
        const nextActive = toggleBtn.dataset.active !== "true";
        await api.updateAlert(toggleBtn.dataset.toggleRule, { is_active: nextActive });
        showToast(nextActive ? "Alert rule enabled" : "Alert rule paused", "info");
        await loadAlertsAndDeliveries();
      } catch (err) {
        showToast(`Failed updating alert rule: ${err.message}`, "error");
      }
      return;
    }
    const delBtn = e.target.closest("[data-delete-rule]");
    if (delBtn) {
      try {
        await api.deleteAlert(delBtn.dataset.deleteRule);
        showToast("Alert rule deleted", "info");
        await loadAlertsAndDeliveries();
      } catch (err) {
        showToast(`Failed deleting alert rule: ${err.message}`, "error");
      }
    }
  });

  $("rotateKeyBtn").addEventListener("click", async () => {
    if (!state.activeProjectId) return;
    try {
      const res = await api.rotateKey(state.activeProjectId);
      state.revealedApiKey = res.api_key;
      const proj = getActiveProject();
      if (proj) proj.api_key_prefix = res.api_key_prefix;
      renderIntegrationPanel();
      showToast("API key rotated & old Redis cache invalidated.", "warn");
    } catch (err) {
      showToast(`Failed rotating key: ${err.message}`, "error");
    }
  });

  $("copyRevealedKeyBtn").addEventListener("click", () => {
    if (state.revealedApiKey) copyText(state.revealedApiKey, "API key copied");
  });
  $("copyRevealedSecretBtn").addEventListener("click", () => {
    if (state.revealedWebhookSecret) copyText(state.revealedWebhookSecret, "Webhook secret copied");
  });
  $("copyPythonBtn").addEventListener("click", () =>
    copyText($("pythonSnippet").textContent, "Python snippet copied")
  );
  $("copyCurlBtn").addEventListener("click", () =>
    copyText($("curlSnippet").textContent, "cURL snippet copied")
  );
}

async function init() {
  setUnauthorizedHandler(() => {
    showToast("Session expired — please sign in again.", "warn");
    logout();
  });

  charts = new TelemetryCharts("latencyChart", "throughputChart");
  socket = new TelemetrySocket({
    onStatus: updateWsBadge,
    onMessage: handleWsMessage,
  });

  bindEvents();
  switchAuthMode("login");

  const token = getToken();
  if (!token) {
    showAuthModal(true);
    return;
  }

  try {
    state.user = await api.me();
    $("userEmailBadge").textContent = state.user.email;
    showAuthModal(false);
    await loadProjects();
  } catch {
    logout();
  }
}

document.addEventListener("DOMContentLoaded", init);