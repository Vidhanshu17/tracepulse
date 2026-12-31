import { API_BASE_URL } from "./config.js";

const TOKEN_KEY = "tp_access_token";
let onUnauthorizedCallback = null;

export function setUnauthorizedHandler(fn) {
  onUnauthorizedCallback = fn;
}

export function getToken() {
  return localStorage.getItem(TOKEN_KEY);
}

export function setToken(token) {
  if (token) {
    localStorage.setItem(TOKEN_KEY, token);
  } else {
    localStorage.removeItem(TOKEN_KEY);
  }
}

async function request(path, options = {}) {
  const headers = { ...(options.headers || {}) };
  const token = getToken();
  if (token && !options.skipAuth) {
    headers["Authorization"] = `Bearer ${token}`;
  }
  if (options.body && !(options.body instanceof FormData)) {
    headers["Content-Type"] = "application/json";
  }

  const response = await fetch(`${API_BASE_URL}${path}`, {
    ...options,
    headers,
    body:
      options.body && typeof options.body !== "string"
        ? JSON.stringify(options.body)
        : options.body,
  });

  if (response.status === 204) {
    return null;
  }

  let data = null;
  const contentType = response.headers.get("content-type") || "";
  if (contentType.includes("application/json")) {
    data = await response.json();
  } else {
    data = await response.text();
  }

  if (!response.ok) {
    if (response.status === 401 && !options.skipAuth && onUnauthorizedCallback) {
      onUnauthorizedCallback();
    }
    let message = `HTTP ${response.status}`;
    if (data && typeof data === "object" && data.detail) {
      if (Array.isArray(data.detail)) {
        message = data.detail.map((d) => d.msg || JSON.stringify(d)).join("; ");
      } else {
        message = String(data.detail);
      }
    } else if (typeof data === "string" && data.trim()) {
      message = data.slice(0, 200);
    }
    const err = new Error(message);
    err.status = response.status;
    throw err;
  }

  return data;
}

export const api = {
  // Auth
  login: (email, password) =>
    request("/api/v1/auth/login", { method: "POST", body: { email, password }, skipAuth: true }),
  register: (email, password, full_name) =>
    request("/api/v1/auth/register", {
      method: "POST",
      body: { email, password, full_name },
      skipAuth: true,
    }),
  demoLogin: () => request("/api/v1/auth/demo", { method: "POST", skipAuth: true }),
  me: () => request("/api/v1/auth/me"),

  // Projects
  listProjects: () => request("/api/v1/projects"),
  createProject: (name, rate_limit_rpm) =>
    request("/api/v1/projects", { method: "POST", body: { name, rate_limit_rpm } }),
  rotateKey: (projectId) =>
    request(`/api/v1/projects/${projectId}/rotate-key`, { method: "POST" }),
  deleteProject: (projectId) =>
    request(`/api/v1/projects/${projectId}`, { method: "DELETE" }),

  // Analytics, Logs, Incidents, Simulator
  getMetrics: (projectId, windowVal = "15m") =>
    request(`/api/v1/projects/${projectId}/metrics?window=${encodeURIComponent(windowVal)}`),
  searchLogs: (projectId, params = {}) => {
    const qs = new URLSearchParams();
    Object.entries(params).forEach(([k, v]) => {
      if (v !== null && v !== undefined && String(v).trim() !== "") {
        qs.set(k, String(v));
      }
    });
    return request(`/api/v1/projects/${projectId}/logs?${qs.toString()}`);
  },
  listIncidents: (projectId, status = "all", sort = "last_seen") =>
    request(
      `/api/v1/projects/${projectId}/incidents?status=${encodeURIComponent(status)}&sort=${encodeURIComponent(sort)}`
    ),
  updateIncident: (incidentId, status) =>
    request(`/api/v1/incidents/${incidentId}`, { method: "PATCH", body: { status } }),
  simulate: (projectId, mode, count = 25) =>
    request(`/api/v1/projects/${projectId}/simulate`, {
      method: "POST",
      body: { mode, count },
    }),

  // Alerts
  listAlerts: (projectId) => request(`/api/v1/projects/${projectId}/alerts`),
  createAlert: (projectId, payload) =>
    request(`/api/v1/projects/${projectId}/alerts`, { method: "POST", body: payload }),
  updateAlert: (ruleId, payload) =>
    request(`/api/v1/alerts/${ruleId}`, { method: "PATCH", body: payload }),
  testAlert: (ruleId) => request(`/api/v1/alerts/${ruleId}/test`, { method: "POST" }),
  deleteAlert: (ruleId) => request(`/api/v1/alerts/${ruleId}`, { method: "DELETE" }),
  listDeliveries: (projectId) => request(`/api/v1/projects/${projectId}/alerts/deliveries`),
};