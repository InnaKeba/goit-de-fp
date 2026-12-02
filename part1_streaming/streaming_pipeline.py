import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    avg,
    col,
    current_timestamp,
    from_json,
    struct,
    to_json,
)
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

MYSQL_HOST = os.getenv("MYSQL_HOST", "mysql")
MYSQL_PORT = os.getenv("MYSQL_PORT", "3306")
MYSQL_DATABASE = os.getenv("MYSQL_DATABASE", "olympic_dataset")
MYSQL_USER = os.getenv("MYSQL_USER", "de_user")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD", "de_pass")
KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")

JDBC_URL = f"jdbc:mysql://{MYSQL_HOST}:{MYSQL_PORT}/{MYSQL_DATABASE}"
INPUT_TOPIC = "athlete_event_results"
OUTPUT_TOPIC = "athlete_enriched_agg"
OUTPUT_TABLE = "athlete_enriched_agg"

spark = (
    SparkSession.builder
    .appName("OlympicStreamingPipeline")
    .config("spark.jars", "/app/mysql-connector-j-8.0.32.jar")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# Зчитування фізичних показників атлетів з MySQL
athlete_bio_df = (
    spark.read.format("jdbc")
    .options(
        url=JDBC_URL,
        driver="com.mysql.cj.jdbc.Driver",
        dbtable="athlete_bio",
        user=MYSQL_USER,
        password=MYSQL_PASSWORD,
    )
    .load()
)


athlete_bio_clean = (
    athlete_bio_df
    .withColumn("height", col("height").cast(DoubleType()))
    .withColumn("weight", col("weight").cast(DoubleType()))
    .filter(col("height").isNotNull() & col("weight").isNotNull())
    .select("athlete_id", "sex", "height", "weight", "country_noc")
)


# Зчитування athlete_event_results з MySQL і запис у Kafka-топік

event_results_mysql = (
    spark.read.format("jdbc")
    .options(
        url=JDBC_URL,
        driver="com.mysql.cj.jdbc.Driver",
        dbtable="athlete_event_results",
        user=MYSQL_USER,
        password=MYSQL_PASSWORD,
    )
    .load()
)

(
    event_results_mysql
    .select(
        col("athlete_id").cast("string").alias("key"),
        to_json(struct("*")).alias("value"),
    )
    .write
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_SERVERS)
    .option("topic", INPUT_TOPIC)
    .save()
)
print(f"Дані з MySQL успішно відправлено в Kafka-топік '{INPUT_TOPIC}'.")


#  Зчитування потоку з Kafkи та парсинг JSON 

event_schema = StructType([
    StructField("edition", StringType(), True),
    StructField("edition_id", IntegerType(), True),
    StructField("country_noc", StringType(), True),
    StructField("sport", StringType(), True),
    StructField("event", StringType(), True),
    StructField("result_id", IntegerType(), True),
    StructField("athlete", StringType(), True),
    StructField("athlete_id", IntegerType(), True),
    StructField("pos", StringType(), True),
    StructField("medal", StringType(), True),
    StructField("isTeamSport", StringType(), True),
])

kafka_raw_stream = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_SERVERS)
    .option("subscribe", INPUT_TOPIC)
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", 100000)
    .load()
)

event_stream_df = (
    kafka_raw_stream
    .select(from_json(col("value").cast("string"), event_schema).alias("data"))
    .select("data.athlete_id", "data.sport", "data.medal")
)

# Об'єднання потоку результатів з Kafka з біологічними даними з MySQL

enriched_stream = event_stream_df.join(athlete_bio_clean, on="athlete_id", how="inner")


# Розрахунок середнього зросту і ваги + додавання timestamp

aggregated_stream = (
    enriched_stream
    .groupBy("sport", "medal", "sex", "country_noc")
    .agg(
        avg("height").alias("avg_height"),
        avg("weight").alias("avg_weight"),
    )
    .withColumn("timestamp", current_timestamp())
)

def foreach_batch_function(batch_df, batch_id):
    if batch_df.isEmpty():
        return

    print(f"Обробка мікробатчу #{batch_id} ({batch_df.count()} рядків)...")

    # Етап 6.а): Запис агрегованих даних у вихідний Kafka топік
    (
        batch_df
        .select(to_json(struct("*")).alias("value"))
        .write
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_SERVERS)
        .option("topic", OUTPUT_TOPIC)
        .save()
    )

    # Запис в MySQL
    (
        batch_df.write
        .format("jdbc")
        .option("url", JDBC_URL)
        .option("driver", "com.mysql.cj.jdbc.Driver")
        .option("dbtable", OUTPUT_TABLE)
        .option("user", MYSQL_USER)
        .option("password", MYSQL_PASSWORD)
        .mode("append")
        .save()
    )


query = (
    aggregated_stream.writeStream
    .foreachBatch(foreach_batch_function)
    .outputMode("update")
    .option("checkpointLocation", "/tmp/checkpoints/olympic_streaming")
    .trigger(availableNow=True)
    .start()
)

query.awaitTermination()
print("Стримінг успішно завершив обробку всіх доступних даних.")
spark.stop()