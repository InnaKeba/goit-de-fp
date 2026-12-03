from datetime import datetime
from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

default_args = {
    "owner": "inna_keba",
    "start_date": datetime(2026, 1, 1),
    "retries": 0,
}

with DAG(
    dag_id="project_solution",
    default_args=default_args,
    schedule=None,
    catchup=False,
    tags=["final_project", "batch_datalake"],
) as dag:

    landing_to_bronze = SparkSubmitOperator(
        task_id="landing_to_bronze",
        application="/opt/airflow/dags/landing_to_bronze.py",
        conn_id="spark_default",
        verbose=True,
    )

    bronze_to_silver = SparkSubmitOperator(
        task_id="bronze_to_silver",
        application="/opt/airflow/dags/bronze_to_silver.py",
        conn_id="spark_default",
        verbose=True,
    )

    silver_to_gold = SparkSubmitOperator(
        task_id="silver_to_gold",
        application="/opt/airflow/dags/silver_to_gold.py",
        conn_id="spark_default",
        verbose=True,
    )

    landing_to_bronze >> bronze_to_silver >> silver_to_gold