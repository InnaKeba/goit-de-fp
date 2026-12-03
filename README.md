# Final Project. Data Engineering (Streaming Pipeline & Batch Data Lake)

Проєкт реалізовано повністю локально у Docker-контейнерах із поділом на два профілі (`part1` та `part2`) для оптимального використання ресурсів.

## Структура проєкту
- `docker-compose.yml` — конфігурація сервісів для обох частин проєкту.
- `Dockerfile.airflow` — кастомний образ Airflow 2.9.3 із Java 17 та PySpark 3.5.3.
- `.env.example` — шаблон змінних оточення (скопіюйте в `.env` перед запуском).
- `part1_streaming/` — скрипти для Частини 1 (`load_mysql.py`, `streaming_pipeline.py`).
- `part2_batch_datalake/dags/` — Spark jobs (`landing_to_bronze.py`, `bronze_to_silver.py`, `silver_to_gold.py`) та Airflow DAG (`project_solution.py`).
- `screenshots/` — скриншоти результатів виконання обох частин.

---

## Частина 1: Building an End-to-End Streaming Pipeline

### Інструкція запуску
1. Створіть файл `.env` на основі `.env.example`.
2. Підніміть контейнери MySQL, Kafka (KRaft) та Spark:
   ```bash
   docker compose --profile part1 up -d