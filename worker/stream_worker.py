"""Потоковый воркер: Kafka -> дедуп -> окна с водяным знаком -> Redis -> инференс -> метрики."""

import json
import os
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse
from urllib.request import urlopen

import redis
from kafka import KafkaConsumer, KafkaProducer
from prometheus_client import Counter, Histogram, generate_latest

BOOTSTRAP = os.environ.get("BOOTSTRAP", "kafka:29092")
REDIS_HOST = os.environ.get("REDIS_HOST", "redis")
MODEL_URL = os.environ.get("MODEL_URL", "http://model_server:8000")
THRESHOLD_X = 1.5
PERSISTENCE = 5
WATERMARK_H = 2

REQUESTS = Counter("stream_events_total", "Событий прочитано из Kafka")
LATE = Counter("stream_late_total", "Событий отброшено водяным знаком")
ALERTS = Counter("stream_alerts_total", "Тревог устойчивого превышения")
E2E = Histogram(
    "stream_e2e_latency_seconds",
    "Задержка от отправки в топик до предикта",
    buckets=(0.005, 0.01, 0.025, 0.05, 0.085, 0.1, 0.25, 0.5, 1.0, 2.5),
)
CHECKPOINT = Histogram(
    "stream_checkpoint_duration_seconds",
    "Длительность снапшота состояния",
    buckets=(0.001, 0.005, 0.01, 0.05, 0.1, 0.5),
)


class MetricsHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        if urlparse(self.path).path == "/metrics":
            body = generate_latest()
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        else:
            self.send_response(404)
            self.end_headers()

    def log_message(self, *args):
        pass


def connect_kafka():
    """Брокер может подниматься дольше контейнера: ждём с повторами, а не падаем на старте."""
    for attempt in range(12):
        try:
            producer = KafkaProducer(
                bootstrap_servers=BOOTSTRAP,
                value_serializer=lambda v: json.dumps(v).encode(),
                key_serializer=lambda k: k.encode(),
            )
            consumer = KafkaConsumer(
                "events",
                bootstrap_servers=BOOTSTRAP,
                group_id="lab5",
                auto_offset_reset="earliest",
                enable_auto_commit=False,
                value_deserializer=lambda v: json.loads(v.decode()),
            )
            return producer, consumer
        except Exception as exc:
            print(f"kafka недоступна (попытка {attempt + 1}): {exc.__class__.__name__}", flush=True)
            time.sleep(5)
    raise SystemExit("kafka так и не поднялась за 60 секунд")


def main():
    store = redis.Redis(host=REDIS_HOST, port=6379, decode_responses=True)
    producer, consumer = connect_kafka()
    metrics = ThreadingHTTPServer(("0.0.0.0", int(os.environ.get("METRICS_PORT", "8001"))), MetricsHandler)
    import threading

    threading.Thread(target=metrics.serve_forever, daemon=True).start()

    seen = set()
    streak = {}
    watermark_ts = 0.0
    watermark = 0.0
    last_commit = time.time()

    print("stream_worker: подписан на events", flush=True)
    while True:
        batch = consumer.poll(timeout_ms=200, max_records=100)
        records = [r for records in batch.values() for r in records]
        for record in records:
            event = record.value
            event_ts = float(event["event_ts"])
            meter = int(event["meter"])
            key = (meter, round(event_ts, 3))
            if key in seen:
                continue
            if event_ts < watermark:
                LATE.inc()
                producer.send("events-late", key=str(meter), value=event)
                continue
            seen.add(key)
            hour = int(event_ts // 3600)
            store.hincrbyfloat(f"win:{meter}:{hour}", "sum", float(event["kwh"]))
            store.hincrby(f"win:{meter}:{hour}", "n", 1)
            total_sum = float(store.hget(f"base:{meter}", "sum") or 0) + float(event["kwh"])
            total_n = int(store.hget(f"base:{meter}", "n") or 0) + 1
            base_mean = total_sum / total_n
            store.hset(f"base:{meter}", mapping={"sum": total_sum, "n": total_n})
            if event["kwh"] > base_mean * THRESHOLD_X:
                streak[meter] = streak.get(meter, 0) + 1
                if streak[meter] >= PERSISTENCE:
                    ALERTS.inc()
                    streak[meter] = 0
                    print(f"тревога: счётчик {meter} выше {THRESHOLD_X}x базы {PERSISTENCE} часов подряд", flush=True)
            else:
                streak[meter] = 0
            mean_kwh = base_mean
            hour_of_day = int((event_ts % 86400) // 3600)
            try:
                t0 = time.perf_counter()
                with urlopen(f"{MODEL_URL}/predict?hour={hour_of_day}&mean_kwh={mean_kwh:.4f}", timeout=2) as r:
                    prediction = json.loads(r.read().decode())["prediction"]
                store.set(f"pred:{meter}", prediction)
                e2e = time.time_ns() / 1e9 - float(event["sent_wall"])
                E2E.observe(max(0.0, e2e))
            except Exception as exc:
                print("инференс недоступен:", exc, flush=True)
            REQUESTS.inc()
            watermark = max(watermark, event_ts)
            watermark_ts = max(watermark_ts, event_ts)
        if records:
            watermark = max(watermark, watermark_ts) - WATERMARK_H * 3600
        if time.time() - last_commit >= 30:
            t0 = time.perf_counter()
            pipe = store.pipeline()
            pipe.set("state:watermark", watermark)
            for meter_id, value in streak.items():
                pipe.hset("state:streaks", str(meter_id), value)
            pipe.execute()
            consumer.commit()
            CHECKPOINT.observe(time.perf_counter() - t0)
            last_commit = time.time()


if __name__ == "__main__":
    main()
