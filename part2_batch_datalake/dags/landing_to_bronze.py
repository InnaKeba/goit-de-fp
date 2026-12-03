import os
import requests
from pyspark.sql import SparkSession

DATA_DIR = "/opt/airflow/data"
LANDING_DIR = os.path.join(DATA_DIR, "landing")
BRONZE_DIR = os.path.join(DATA_DIR, "bronze")
TABLES = ["athlete_bio", "athlete_event_results"]

os.makedirs(LANDING_DIR, exist_ok=True)
os.makedirs(BRONZE_DIR, exist_ok=True)


def download_data(table_name):
    url = f"https://ftp.goit.study/neoversity/{table_name}.csv"
    local_path = os.path.join(LANDING_DIR, f"{table_name}.csv")
    print(f"Downloading from {url}")
    response = requests.get(url)
    if response.status_code == 200:
        with open(local_path, "wb") as file:
            file.write(response.content)
        print(f"File downloaded successfully and saved as {local_path}")
        return local_path
    else:
        exit(f"Failed to download {table_name}. Status code: {response.status_code}")


spark = SparkSession.builder.appName("LandingToBronze").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

for table in TABLES:
    csv_path = download_data(table)
    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .option("quote", '"')
        .option("escape", '"')
        .csv(csv_path)
    )

    output_path = os.path.join(BRONZE_DIR, table)
    df.write.mode("overwrite").parquet(output_path)
    print(f"=== Bronze table: {table} ===")
    df.show(20)

spark.stop()