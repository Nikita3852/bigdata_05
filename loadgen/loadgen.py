"""Генератор потока: 25 событий/с в топик events, 4% с опозданием 5 часов."""

import json
import os
import random
import time

from kafka import KafkaProducer

BOOTSTRAP = os.environ.get("BOOTSTRAP", "kafka:29092")
RATE = float(os.environ.get("RATE", "25"))
DURATION = float(os.environ.get("DURATION_SEC", "120"))
LATE_SHARE = float(os.environ.get("LATE_SHARE", "0.04"))
LATE_SEC = float(os.environ.get("LATE_HOURS", "5")) * 3600


def main():
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode(),
        key_serializer=lambda k: str(k).encode(),
        linger_ms=5,
    )
    now = time.time()
    deadline = now + DURATION
    produced = late_count = 0
    while time.time() < deadline:
        meter = random.randrange(30)
        kwh = round(random.uniform(0.4, 2.5), 3)
        # базовая линия около 1.45, тревога требует 1.5x базы: без аномалии почти не срабатывает
        if meter < 5 and random.random() < 0.9:
            kwh = round(random.uniform(2.3, 2.5), 3)
        event_ts = time.time() - 3600  # событие «за предыдущий час»
        if random.random() < LATE_SHARE:
            event_ts -= LATE_SEC
            late_count += 1
        producer.send(
            "events",
            key=meter,
            value={"meter": meter, "event_ts": event_ts, "kwh": kwh, "sent_wall": time.time()},
        )
        produced += 1
        time.sleep(1.0 / RATE)
    producer.flush()
    print(f"PRODUCED={produced}")
    print(f"LATE={late_count}")


if __name__ == "__main__":
    main()
