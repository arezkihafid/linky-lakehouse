"""
DAG Airflow — Pipeline Energie Linky
Schedule : toutes les heures
  1. silver_processing  : Bronze (MinIO NDJSON) → Silver (MinIO Parquet nettoyé)
  2. gold_aggregation   : Silver (MinIO Parquet) → Gold (PostgreSQL TimescaleDB)
"""
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator

SPARK_MASTER   = "spark://spark-master:7077"
SILVER_SCRIPT  = "/opt/airflow/processing/silver/spark_silver.py"
GOLD_SCRIPT    = "/opt/airflow/processing/gold/spark_gold.py"

PACKAGES_SILVER = (
    "org.apache.hadoop:hadoop-aws:3.3.4,"
    "com.amazonaws:aws-java-sdk-bundle:1.12.262"
)
PACKAGES_GOLD = (
    "org.apache.hadoop:hadoop-aws:3.3.4,"
    "com.amazonaws:aws-java-sdk-bundle:1.12.262,"
    "org.postgresql:postgresql:42.7.3"
)

S3A_CONF = " ".join([
    "--conf spark.hadoop.fs.s3a.endpoint=http://minio:9000",
    "--conf spark.hadoop.fs.s3a.access.key=minioadmin",
    "--conf spark.hadoop.fs.s3a.secret.key=minioadmin123",
    "--conf spark.hadoop.fs.s3a.path.style.access=true",
    "--conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem",
    "--conf spark.sql.session.timeZone=UTC",
    "--conf spark.driver.memory=1g",
    "--conf spark.executor.memory=1g",
])

ENV_VARS = {
    "MINIO_ENDPOINT":    os.getenv("MINIO_ENDPOINT",    "http://minio:9000"),
    "MINIO_USER":        os.getenv("MINIO_USER",        "minioadmin"),
    "MINIO_PASSWORD":    os.getenv("MINIO_PASSWORD",    "minioadmin123"),
    "POSTGRES_HOST":     os.getenv("POSTGRES_HOST",     "postgres"),
    "POSTGRES_PORT":     os.getenv("POSTGRES_PORT",     "5432"),
    "POSTGRES_DB":       os.getenv("POSTGRES_DB",       "energie"),
    "POSTGRES_USER":     os.getenv("POSTGRES_USER",     "energie_user"),
    "POSTGRES_PASSWORD": os.getenv("POSTGRES_PASSWORD", "energie_pass"),
}

default_args = {
    "owner":            "energie-team",
    "retries":          2,
    "retry_delay":      timedelta(minutes=5),
    "email_on_failure": False,
}

with DAG(
    dag_id="energie_pipeline",
    description="Pipeline Linky : Bronze → Silver → Gold (PostgreSQL)",
    schedule="0 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["energie", "linky", "spark"],
) as dag:

    def log_run_info(**context):
        print(f"Pipeline Energie — run_id={context['run_id']}, date={context['ds']}")
        print(f"  Silver : {SILVER_SCRIPT}")
        print(f"  Gold   : {GOLD_SCRIPT}")
        print(f"  Master : {SPARK_MASTER}")

    start = PythonOperator(
        task_id="log_run_info",
        python_callable=log_run_info,
    )

    silver_job = BashOperator(
        task_id="silver_processing",
        bash_command=(
            f"spark-submit "
            f"--master {SPARK_MASTER} "
            f"--packages {PACKAGES_SILVER} "
            f"{S3A_CONF} "
            f"{SILVER_SCRIPT}"
        ),
        env=ENV_VARS,
        append_env=True,
    )

    gold_job = BashOperator(
        task_id="gold_aggregation",
        bash_command=(
            f"spark-submit "
            f"--master {SPARK_MASTER} "
            f"--packages {PACKAGES_GOLD} "
            f"{S3A_CONF} "
            f"{GOLD_SCRIPT}"
        ),
        env=ENV_VARS,
        append_env=True,
    )

    start >> silver_job >> gold_job
