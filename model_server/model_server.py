"""Модельный сервер: HTTP-инференс и метрики Prometheus на одном порту."""

import json
import math
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

from prometheus_client import Counter, Histogram, generate_latest

REQUESTS = Counter("predict_requests_total", "HTTP запросы к /predict", ["code"])
LATENCY = Histogram(
    "predict_latency_seconds",
    "Время инференса",
    buckets=(0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.2, 0.5, 1.0),
)


def predict(hour, mean_kwh):
    """Учебная линейная модель: базовая линия счётчика с суточной поправкой."""
    day_factor = 1.0 + 0.2 * math.sin((hour - 6) / 24 * 2 * math.pi)
    return 0.35 * day_factor + 0.65 * mean_kwh


class Handler(BaseHTTPRequestHandler):
    def _send(self, code, body, content_type="application/json"):
        payload = body if isinstance(body, bytes) else body.encode()
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def do_GET(self):
        url = urlparse(self.path)
        if url.path == "/health":
            self._send(200, '{"status":"ok"}')
            return
        if url.path == "/metrics":
            self._send(200, generate_latest(), "text/plain; version=0.0.4; charset=utf-8")
            return
        if url.path != "/predict":
            self._send(404, '{"error":"not found"}')
            return
        try:
            hour = int(parse_qs(url.query)["hour"][0])
            mean_kwh = float(parse_qs(url.query)["mean_kwh"][0])
            if not (0 <= hour < 24 and 0 <= mean_kwh <= 10):
                raise ValueError
        except (KeyError, ValueError):
            REQUESTS.labels(code="400").inc()
            self._send(400, '{"error":"нужны hour в [0;24) и mean_kwh в [0;10]"}')
            return
        with LATENCY.time():
            value = predict(hour, mean_kwh)
        REQUESTS.labels(code="200").inc()
        self._send(200, json.dumps({"prediction": round(value, 4)}))

    def log_message(self, *args):
        pass


def make_server(host="127.0.0.1", port=0):
    return ThreadingHTTPServer((host, port), Handler)


if __name__ == "__main__":
    server = make_server("0.0.0.0", int(os.environ.get("PORT", "8000")))
    print("model_server:", server.server_address, "- /predict /health /metrics", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        server.shutdown()
