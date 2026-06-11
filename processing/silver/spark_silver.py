"""
Silver Layer — MinIO Bronze (NDJSON) → MinIO Silver (Parquet nettoyé)
Lancer avec :
  spark-submit --packages org.apache.hadoop:hadoop-aws:3.3.4,\
               com.amazonaws:aws-java-sdk-bundle:1.12.262 \
               spark_silver.py
"""
import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    StringType, DoubleType, BooleanType, TimestampType,
)

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_USER = os.getenv("MINIO_USER", "minioadmin")
MINIO_PASSWORD = os.getenv("MINIO_PASSWORD", "minioadmin123")

BRONZE_PATH = "s3a://bronze/"
SILVER_PATH = "s3a://silver/"

RAW_SCHEMA = StructType([
    StructField("compteur_id",           StringType(),  True),
    StructField("zone",                  StringType(),  True),
    StructField("timestamp",             StringType(),  True),
    StructField("consommation_kwh",      DoubleType(),  True),
    StructField("tension_v",             DoubleType(),  True),
    StructField("intensite_a",           DoubleType(),  True),
    StructField("puissance_w",           DoubleType(),  True),
    StructField("puissance_souscrite_kw",DoubleType(),  True),
    StructField("qualite_signal",        StringType(),  True),
    StructField("anomalie",              BooleanType(), True),
])


def create_spark() -> SparkSession:
    spark = (
        SparkSession.builder
        .appName("EnergieSilverLayer")
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", MINIO_USER)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_PASSWORD)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def run(spark: SparkSession):
    print("Silver: lecture Bronze...")
    df_raw = (
        spark.read
        .schema(RAW_SCHEMA)
        .json(BRONZE_PATH)
    )

    print(f"Silver: {df_raw.count()} lignes brutes lues")

    df_clean = (
        df_raw
        # 1. Cast timestamp
        .withColumn("event_time", F.to_timestamp("timestamp"))
        # 2. Suppression des lignes sans timestamp ou compteur_id
        .filter(F.col("event_time").isNotNull() & F.col("compteur_id").isNotNull())
        # 3. Validation physique des mesures
        .filter(
            (F.col("consommation_kwh") >= 0) &
            (F.col("consommation_kwh") <= 10) &
            (F.col("tension_v").between(100, 300)) &
            (F.col("intensite_a") >= 0) &
            (F.col("puissance_w") >= 0)
        )
        # 4. Dédoublonnage (même compteur + même timestamp)
        .dropDuplicates(["compteur_id", "event_time"])
        # 5. Enrichissement
        .withColumn("date", F.to_date("event_time"))
        .withColumn("heure", F.hour("event_time"))
        .withColumn(
            "tranche_horaire",
            F.when(F.col("heure").between(7, 9),  "matin_pointe")
             .when(F.col("heure").between(18, 22), "soir_pointe")
             .when(F.col("heure").between(23, 5),  "nuit_creuse")
             .otherwise("journee_normale")
        )
        .drop("timestamp")
    )

    nb_clean = df_clean.count()
    nb_rejets = df_raw.count() - nb_clean
    print(f"Silver: {nb_clean} lignes valides, {nb_rejets} rejetées")

    # Écriture Parquet partitionné par date
    (
        df_clean.write
        .mode("append")
        .partitionBy("date")
        .parquet(SILVER_PATH)
    )
    print(f"Silver: données écrites dans {SILVER_PATH}")


if __name__ == "__main__":
    spark = create_spark()
    run(spark)
    spark.stop()
