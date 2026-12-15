// Automatically uses local FastAPI on localhost; update PROD_API_BASE_URL before Vercel deploy in Section 8.
const PROD_API_BASE_URL = "https://tracepulse-api.onrender.com";

const isLocalHost =
  window.location.hostname === "localhost" ||
  window.location.hostname === "127.0.0.1" ||
  window.location.hostname === "";

export const API_BASE_URL = (
  window.TRACEPULSE_API_URL ||
  localStorage.getItem("tp_api_base_url") ||
  (isLocalHost ? "http://localhost:8000" : PROD_API_BASE_URL)
).replace(/\/+$/, "");

export const WS_BASE_URL = API_BASE_URL.replace(/^http/i, "ws");