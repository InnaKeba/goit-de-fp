import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, current_timestamp
from pyspark.sql.types import DoubleType

DATA_DIR = "/opt/airflow/data"
SILVER_DIR = os.path.join(DATA_DIR, "silver")
GOLD_DIR = os.path.join(DATA_DIR, "gold")

os.makedirs(GOLD_DIR, exist_ok=True)

spark = SparkSession.builder.appName("SilverToGold").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

bio_df = spark.read.parquet(os.path.join(SILVER_DIR, "athlete_bio"))
events_df = spark.read.parquet(os.path.join(SILVER_DIR, "athlete_event_results"))

bio_clean = (
    bio_df
    .withColumn("height", col("height").cast(DoubleType()))
    .withColumn("weight", col("weight").cast(DoubleType()))
    .filter(col("height").isNotNull() & col("weight").isNotNull())
    .select("athlete_id", "sex", "height", "weight", "country_noc")
)

events_clean = events_df.select("athlete_id", "sport", "medal")

gold_df = (
    events_clean
    .join(bio_clean, on="athlete_id", how="inner")
    .groupBy("sport", "medal", "sex", "country_noc")
    .agg(
        avg("height").alias("avg_height"),
        avg("weight").alias("avg_weight"),
    )
    .withColumn("timestamp", current_timestamp())
)

output_path = os.path.join(GOLD_DIR, "avg_stats")
gold_df.write.mode("overwrite").parquet(output_path)

print("=== Gold table: avg_stats ===")
gold_df.show(20)

spark.stop()