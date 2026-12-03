import os
import re
from pyspark.sql import SparkSession
from pyspark.sql.functions import udf
from pyspark.sql.types import StringType

DATA_DIR = "/opt/airflow/data"
BRONZE_DIR = os.path.join(DATA_DIR, "bronze")
SILVER_DIR = os.path.join(DATA_DIR, "silver")
TABLES = ["athlete_bio", "athlete_event_results"]

os.makedirs(SILVER_DIR, exist_ok=True)


def clean_text(text):
    if text is None:
        return None
    return re.sub(r'[^a-zA-Z0-9,.\"\']', '', str(text))


clean_text_udf = udf(clean_text, StringType())

spark = SparkSession.builder.appName("BronzeToSilver").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

for table in TABLES:
    input_path = os.path.join(BRONZE_DIR, table)
    df = spark.read.parquet(input_path)

    for field in df.schema.fields:
        if isinstance(field.dataType, StringType):
            df = df.withColumn(field.name, clean_text_udf(df[field.name]))

    df = df.dropDuplicates()

    output_path = os.path.join(SILVER_DIR, table)
    df.write.mode("overwrite").parquet(output_path)
    print(f"=== Silver table: {table} ===")
    df.show(20)

spark.stop()