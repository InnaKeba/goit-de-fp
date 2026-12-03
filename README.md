@'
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
   ```
3. Завантажте вихідні дані з FTP у локальну базу `olympic_dataset`:
   ```bash
   docker exec -it fp_spark /opt/spark/bin/spark-submit --jars /app/mysql-connector-j-8.0.32.jar /app/load_mysql.py
   ```
4. Запустіть стримінговий пайплайн (MySQL → Kafka → Spark Streaming → FanOut у Kafka та MySQL):
   ```bash
   docker exec -it fp_spark /opt/spark/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 --jars /app/mysql-connector-j-8.0.32.jar /app/streaming_pipeline.py
   ```
5. Перевірте повідомлення у вихідному Kafka-топіку `athlete_enriched_agg`:
   ```bash
   docker exec -it fp_kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic athlete_enriched_agg --from-beginning --max-messages 10
   ```
6. Після завершення зупиніть контейнери:
   ```bash
   docker compose --profile part1 down
   ```

### Результати Частина 1
**MySQL (`olympic_dataset.athlete_enriched_agg`):**
![MySQL Result](screenshots/FP_1_MySQL.png)

**Kafka (`athlete_enriched_agg`):**
![Kafka Result](screenshots/FP_1_Kafka.png)

---

## Частина 2: Building an End-to-End Batch Data Lake

### Інструкція запуску
1. Зберіть та запустіть контейнер Airflow + Spark:
   ```bash
   docker compose --profile part2 up -d --build
   ```
2. Відкрийте Airflow UI за адресою `[http://127.0.0.1:8080](http://127.0.0.1:8080)` (логін/пароль: `admin` / `admin`).
3. Запустіть DAG **`project_solution`** (`landing_to_bronze` → `bronze_to_silver` → `silver_to_gold`).
4. Після завершення зупиніть контейнер:
   ```bash
   docker compose --profile part2 down
   ```

### Результати Частина 2
**Graph відпрацьованого DAG:**
![DAG Graph](screenshots/FP_2_Graph.png)

**Логи `landing_to_bronze`:**
![Bronze Logs](screenshots/FP_2_logs_bronze.png)

**Логи `bronze_to_silver`:**
![Silver Logs](screenshots/FP_2_logs_silver.png)

**Логи `silver_to_gold`:**
![Gold Logs](screenshots/FP_2_logs_gold.png)
'@ | Out-File -FilePath "README.md" -Encoding utf8