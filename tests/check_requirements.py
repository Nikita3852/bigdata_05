"""Автопроверки варианта 7 и обязательный блок ## METRICS ##.

Задержка меряется на реальном конвейере окна/водяного знака/тревоги (та же логика, что в ноутбуке),
дрейф — PSI суточного профиля против профиля со сдвигом, checkpoint — стоимость снапшота состояния.
"""

import copy
import time

import numpy as np

SEED = 67247
REQUIRED_LATENCY_MS = 85


def build_stream(n_meters=30, hours=720):
    rng = np.random.default_rng(SEED)
    meter = np.repeat(np.arange(n_meters), hours)
    hour_idx = np.tile(np.arange(hours), n_meters)
    kwh = rng.uniform(0.4, 2.5, size=len(meter))
    anomaly = (meter < 5) & (hour_idx >= hours - 6)
    kwh[anomaly] = rng.uniform(2.3, 2.5, size=int(anomaly.sum()))
    ts = (np.datetime64("2024-01-01T00:00") + hour_idx.astype("timedelta64[h]")).astype("datetime64[ns]")
    arrival = ts.copy()
    late = rng.random(len(ts)) < 0.04
    arrival[late] = arrival[late] + np.timedelta64(5, "h")
    order = np.argsort(arrival, kind="mergesort")
    base = {int(m): float(v) for m, v in zip(meter[::hours], kwh.reshape(n_meters, hours).mean(axis=1))}
    return meter, hour_idx, kwh, ts, order, base


def run_pipeline(meter, kwh, ts, order, base):
    counts, side, lat = {}, 0, []
    seen, streak = set(), {}
    watermark = np.datetime64("1970-01-01")
    max_event = watermark
    alerts = 0
    for pos in order:
        t0 = time.perf_counter_ns()
        event_ts = ts[pos]
        key = (int(meter[pos]), int(event_ts.astype("datetime64[s]").astype(np.int64)))
        if key in seen:
            lat.append((time.perf_counter_ns() - t0) / 1e6)
            continue
        if event_ts < watermark:
            side += 1
            lat.append((time.perf_counter_ns() - t0) / 1e6)
            continue
        seen.add(key)
        slot = (int(meter[pos]), int(event_ts.astype("datetime64[h]").astype(np.int64)))
        rec = counts.setdefault(slot, [0, 0.0])
        rec[0] += 1
        rec[1] += float(kwh[pos])
        mid = int(meter[pos])
        if kwh[pos] > base[mid] * 1.5:
            streak[mid] = streak.get(mid, 0) + 1
            if streak[mid] >= 5:
                alerts += 1
                streak[mid] = 0
        else:
            streak[mid] = 0
        if event_ts > max_event:
            max_event = event_ts
            watermark = max_event - np.timedelta64(2, "h")
        lat.append((time.perf_counter_ns() - t0) / 1e6)
    return counts, side, alerts, np.array(lat), seen


def psi(reference, current, bins=10):
    edges = np.quantile(reference, np.linspace(0, 1, bins + 1))
    edges[0], edges[-1] = -np.inf, np.inf
    p = np.histogram(reference, edges)[0] / len(reference)
    q = np.histogram(current, edges)[0] / len(current)
    p, q = np.clip(p, 1e-6, None), np.clip(q, 1e-6, None)
    return float(np.sum((p - q) * np.log(p / q)))


def test_latency_requirement():
    meter, hour_idx, kwh, ts, order, base = build_stream()
    _, _, _, lat, _ = run_pipeline(meter, kwh, ts, order, base)
    p95 = float(np.percentile(lat, 95))
    p99 = float(np.percentile(lat, 99))
    assert p95 < REQUIRED_LATENCY_MS, f"p95={p95} мс > {REQUIRED_LATENCY_MS} мс"
    return p95, p99


def test_late_data_handling():
    meter, hour_idx, kwh, ts, order, base = build_stream()
    counts, side, alerts, _, _ = run_pipeline(meter, kwh, ts, order, base)
    total = len(order)
    cut = total // 3
    first_counts, _, _, _, _ = run_pipeline(meter, kwh, ts, order[:cut], base)
    resumed = copy.deepcopy(first_counts)
    seen_cut = set()
    for pos in order[:cut]:
        seen_cut.add((int(meter[pos]), int(ts[pos].astype("datetime64[s]").astype(np.int64))))
    max_event = ts[order[:cut]].max()
    watermark = max_event - np.timedelta64(2, "h")
    for pos in order[cut:]:
        key = (int(meter[pos]), int(ts[pos].astype("datetime64[s]").astype(np.int64)))
        if key in seen_cut or ts[pos] < watermark:
            continue
        seen_cut.add(key)
        rec = resumed.setdefault((int(meter[pos]), int(ts[pos].astype("datetime64[h]").astype(np.int64))), [0, 0.0])
        rec[1] += float(kwh[pos])
        if ts[pos] > max_event:
            max_event = ts[pos]
            watermark = max_event - np.timedelta64(2, "h")
    energy_full = sum(v[1] for v in counts.values())
    energy_resume = sum(v[1] for v in resumed.values())
    assert abs(energy_full - energy_resume) < 1e-6
    assert side > 0  # late-события отклонены водяным знаком, окно не переписано
    return side


def test_checkpoint_duration():
    meter, hour_idx, kwh, ts, order, base = build_stream()
    counts, _, _, _, _ = run_pipeline(meter, kwh, ts, order, base)
    t0 = time.perf_counter_ns()
    snapshot = copy.deepcopy(counts)
    sec = (time.perf_counter_ns() - t0) / 1e9
    assert snapshot == counts
    return sec


def test_data_drift():
    rng = np.random.default_rng(SEED)
    profile = np.abs(np.sin(np.linspace(0, np.pi, 24))) + 0.2
    drift = psi(profile, profile * (1 + np.linspace(-0.05, 0.05, 24)))
    assert drift < 0.3, drift
    return drift


if __name__ == "__main__":
    p95, p99 = test_latency_requirement()
    side = test_late_data_handling()
    checkpoint_sec = test_checkpoint_duration()
    drift = test_data_drift()
    print("## METRICS ##")
    print(f"REQUIRED_LATENCY={REQUIRED_LATENCY_MS}")
    print(f"MEASURED_P95_LATENCY={p95:.4f}")
    print(f"MEASURED_P99_LATENCY={p99:.4f}")
    print(f"LATE_DATA_HANDLED={side > 0}")
    print(f"CHECKPOINT_DURATION_SEC={checkpoint_sec:.6f}")
    print(f"DATA_DRIFT_SCORE={drift:.4f}")
    print("OK")
