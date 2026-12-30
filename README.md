# Разбор вложенных JSON-логов и детекция аномалий (`PySpark`)

Пайплайн обработки вложенных событийных логов (JSONL) в **PySpark**: строгая схема `StructType`, разворачивание массивов событий через `explode`, расчёт статистики по типам событий и дням, автоматическое выявление аномального всплеска ошибок с помощью скользящего 7-дневного baseline и `z-score` через оконные функции (`Window`) и разбор первопричины (root cause).

> Проект выполнен на воспроизводимом генераторе вложенных логов приложения (9 000 сессий → **31 504 события** за 30 дней, `seed=42`).

## Основные результаты

- **Объём после `explode`**: **31 504 события** (639 ошибок; фоновый error rate в обычные дни — **1.90%**).
- **Обнаруженная аномалия**: **2025-11-18** доля ошибок выросла до **5.39%** (53 ошибки из 983 событий) при 7-дневном baseline **1.89%** (`z-score = 8.54`).
- **Root Cause**: разбор аномального дня по платформе, версии и коду ошибки показал, что всплеск вызван ошибкой `PAYMENT_TIMEOUT_504` на шагах `checkout_start` и `payment_submit` в релизе **Android `v2.4.0`**. После выката хотфикса `v2.4.1` 20 ноября метрика вернулась к норме.

Подробные таблицы по типам событий и срезам ошибок — в [reports/anomaly_report.md](reports/anomaly_report.md).

## Визуализации

![Динамика доли ошибок и аномалия](reports/figures/daily_errors_anomaly.png)
![Статистика по типам событий](reports/figures/event_types_breakdown.png)

## Структура проекта

```text
├── src/
│   ├── generate_logs.py         # Генератор вложенных JSONL-логов с инъекцией инцидента
│   └── analyze_logs_pyspark.py  # PySpark ETL: StructType, explode, Window z-score, графики и отчёт
├── reports/
│   ├── anomaly_report.md        # Итоговый отчёт с root-cause анализом
│   └── figures/                 # Графики аномалии и распределения событий
├── tests/
│   └── test_logs_pipeline.py    # PySpark автотесты на explode и детекцию инцидента
└── requirements.txt
```

## Запуск

```bash
pip install -r requirements.txt
python -m src.generate_logs
python -m src.analyze_logs_pyspark
pytest -v
```
