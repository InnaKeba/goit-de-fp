import os
import urllib.request
from pyspark.sql import SparkSession

MYSQL_HOST = os.getenv("MYSQL_HOST", "mysql")
MYSQL_PORT = os.getenv("MYSQL_PORT", "3306")
MYSQL_DATABASE = os.getenv("MYSQL_DATABASE", "olympic_dataset")
MYSQL_USER = os.getenv("MYSQL_USER", "de_user")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD", "de_pass")

JDBC_URL = f"jdbc:mysql://{MYSQL_HOST}:{MYSQL_PORT}/{MYSQL_DATABASE}"
FTP_BASE_URL = "https://ftp.goit.study/neoversity/"
TABLES = ["athlete_bio", "athlete_event_results"]

spark = (
    SparkSession.builder
    .appName("LoadFTPToMySQL")
    .config("spark.jars", "/app/mysql-connector-j-8.0.32.jar")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

for table in TABLES:
    csv_url = f"{FTP_BASE_URL}{table}.csv"
    local_path = f"/tmp/{table}.csv"

    print(f"Downloading {csv_url}...")
    urllib.request.urlretrieve(csv_url, local_path)

    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .option("quote", '"')
        .option("escape", '"')
        .csv(local_path)
    )

    print(f"Writing table '{table}' ({df.count()} rows) to MySQL...")
    (
        df.write
        .format("jdbc")
        .option("url", JDBC_URL)
        .option("driver", "com.mysql.cj.jdbc.Driver")
        .option("dbtable", table)
        .option("user", MYSQL_USER)
        .option("password", MYSQL_PASSWORD)
        .mode("overwrite")
        .save()
    )
    print(f"Table '{table}' loaded successfully:")
    df.show(5, truncate=False)

spark.stop()