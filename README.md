# Лабораторная работа 5. Потоковая обработка

Студент: Билле Никита Андреевич, группа ПИм-251. Вариант 7.

Уникальное требование: p95 < 85 мс.
Сценарий: тревога по устойчивому превышению базовой линии (1.5× на протяжении 5 часов подряд).
Источник-аналог: https://archive.ics.uci.edu/dataset/235/individual+household+electric+power+consumption

## Состав

- `worker/stream_worker.py` — потоковый воркер: Kafka → дедупликация по ключу → часовые окна с водяным знаком 2 часа → late-события в топик `events-late` → признаки из Redis → `/predict` model server → метрики Prometheus;
- `model_server/model_server.py` — HTTP-инференс `/predict` с метриками (учебная линейная модель);
- `loadgen/loadgen.py` — генератор потока: 25 событий/с в топик `events`, 4% с опозданием 5 часов;
- `docker-compose.yml` — Zookeeper + Kafka (cp-7.3.0), Redis, модель, воркер, loadgen, Prometheus, Grafana;
- `monitoring/` — scrape-конфиг, алерты (StreamP95High > 85 мс, LateShareHigh > 10%), дашборд Grafana на три панели;
- `tests/check_requirements.py` — автопроверки и обязательный блок `## METRICS ##`;
- `notebook.ipynb` — локальный прогон того же контракта: окна, watermark, exactly-once, задержка, дрейф.

## Запуск

```text
pip install -r requirements.txt
jupyter notebook notebook.ipynb
python tests/check_requirements.py
```

Стенд:

```text
docker compose up --build -d
docker compose logs loadgen        # PRODUCED, LATE
docker compose logs worker | tail  # тревоги и опоздавшие события
docker compose down -v
```

Prometheus: http://localhost:9090 (`stream_e2e_latency_seconds_*`, `stream_events_total`, `stream_late_total`, `stream_alerts_total`), Grafana: http://localhost:3001, анонимный viewer, дашборд «Streaming».

## Что честно, а что нет

Потоковая система — собственный воркер на kafka-python, а не кластер Flink/Spark: контракт джобы (окна, watermark, exactly-once по ключу) тот же, но UI Flink в стенде нет. Feature Store — Redis с бегущими суммами по счётчикам. Модель инференса — учебная линейная формула, не обученная модель. Данные синтетические, seed 67247.

## Итог

Опоздавшие события не переписывают закрытое окно и уходят в `events-late`. Сквозная задержка на стенде — миллисекунды при пороге 85 мс. Пять обязательных метрик печатают ноутбук и `tests/check_requirements.py`.
