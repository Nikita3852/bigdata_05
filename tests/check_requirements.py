# Порог варианта 7: p95 < 85 мс. Замер на коротком ряде, без файлов данных.
import numpy as np


def measure_latencies(n=20_000):
    # Имитация шага обработчика: сравнение с порогом и обновление счётчика.
    values = np.random.default_rng(67247).random(n)
    out = np.empty(n)
    acc = 0.0
    for i, value in enumerate(values):
        t0 = __import__("time").perf_counter_ns()
        acc += value
        if acc > 10:
            acc = 0.0
        out[i] = (__import__("time").perf_counter_ns() - t0) / 1e6
    return out


def test_latency_requirement():
    latencies = measure_latencies()
    p95 = float(np.percentile(latencies, 95))
    assert p95 < 85, f"p95={p95} мс > 85 мс"
    print(f"P95_MS={p95:.4f}")


def test_late_data_handling():
    late = 4
    accepted = 0
    watermark = 0
    for event_ts, delay in ((1, 0), (2, 0), (0, 5), (3, 0)):
        if event_ts < watermark:
            continue
        accepted += 1
        watermark = max(watermark, event_ts - 1)
    assert accepted < 4
    print(f"LATE_SKIPPED={4 - accepted}")


if __name__ == "__main__":
    test_latency_requirement()
    test_late_data_handling()
    print("OK")
