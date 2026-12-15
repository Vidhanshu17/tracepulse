import { WS_BASE_URL } from "./config.js";

export class TelemetrySocket {
  constructor({ onStatus, onMessage }) {
    this.onStatus = onStatus;
    this.onMessage = onMessage;
    this.ws = null;
    this.projectId = null;
    this.token = null;
    this.shouldReconnect = false;
    this.reconnectDelayMs = 1000;
    this.reconnectTimer = null;
    this.pingTimer = null;
  }

  connect(projectId, token) {
    this.disconnect();
    if (!projectId || !token) return;

    this.projectId = projectId;
    this.token = token;
    this.shouldReconnect = true;
    this.reconnectDelayMs = 1000;
    this._open();
  }

  _open() {
    if (!this.shouldReconnect) return;
    this.onStatus("connecting");

    const url = `${WS_BASE_URL}/ws/projects/${encodeURIComponent(this.projectId)}?token=${encodeURIComponent(this.token)}`;
    const socket = new WebSocket(url);
    this.ws = socket;

    socket.onopen = () => {
      if (this.ws !== socket) return;
      this.reconnectDelayMs = 1000;
      this.onStatus("connected");
      this._startPing();
    };

    socket.onmessage = (event) => {
      if (this.ws !== socket) return;
      try {
        const frame = JSON.parse(event.data);
        if (frame.type !== "pong") {
          this.onMessage(frame);
        }
      } catch (err) {
        console.warn("Malformed WebSocket frame:", err);
      }
    };

    socket.onerror = () => {
      if (this.ws !== socket) return;
      this.onStatus("reconnecting");
    };

    socket.onclose = (ev) => {
      if (this.ws !== socket) return;
      this._stopPing();
      this.ws = null;

      if (!this.shouldReconnect || ev.code === 1008) {
        this.onStatus("disconnected");
        return;
      }

      this.onStatus("reconnecting");
      const delay = this.reconnectDelayMs;
      this.reconnectDelayMs = Math.min(this.reconnectDelayMs * 2, 15000);
      this.reconnectTimer = window.setTimeout(() => this._open(), delay);
    };
  }

  _startPing() {
    this._stopPing();
    this.pingTimer = window.setInterval(() => {
      if (this.ws && this.ws.readyState === WebSocket.OPEN) {
        this.ws.send("ping");
      }
    }, 25000);
  }

  _stopPing() {
    if (this.pingTimer) {
      window.clearInterval(this.pingTimer);
      this.pingTimer = null;
    }
  }

  disconnect() {
    this.shouldReconnect = false;
    this._stopPing();
    if (this.reconnectTimer) {
      window.clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    if (this.ws) {
      const s = this.ws;
      this.ws = null;
      try {
        s.close(1000, "Client switch");
      } catch {
        // ignore close errors
      }
    }
    this.onStatus("disconnected");
  }
}