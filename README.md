# Лабораторная работа 5. Потоковая обработка

Студент: Билле Никита Андреевич, группа ПИм-251. Вариант 7.

Уникальное требование: p95 < 85 мс.  
Сценарий: тревога по устойчивому перерасходу, не суточный прогноз.  
Источник-аналог: https://archive.ics.uci.edu/dataset/235/individual+household+electric+power+consumption  
Файлов данных нет.

## Запуск

```text
pip install -r requirements.txt
jupyter notebook notebook.ipynb
python tests/check_requirements.py
```

Кластер Kafka и Flink не поднимается: контракт окон, водяного знака и exactly-once проверяется локальным обработчиком на том же ряде.

## Итог

Опоздавшие события не переписывают закрытое окно. Порог задержки пройден.
