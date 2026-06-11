"""
Gold Layer — MinIO Silver (Parquet) → PostgreSQL TimescaleDB
Agrégations : consommation horaire + journalière par compteur + anomalies
"""
import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_USER     = os.getenv("MINIO_USER",     "minioadmin")
MINIO_PASSWORD = os.getenv("MINIO_PASSWORD", "minioadmin123")

SILVER_PATH = "s3a://silver/"

PG_HOST     = os.getenv("POSTGRES_HOST",     "postgres")
PG_PORT     = os.getenv("POSTGRES_PORT",     "5432")
PG_DB       = os.getenv("POSTGRES_DB",       "energie")
PG_USER     = os.getenv("POSTGRES_USER",     "energie_user")
PG_PASSWORD = os.getenv("POSTGRES_PASSWORD", "energie_pass")

JDBC_URL = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}"
JDBC_PROPS = {
    "user": PG_USER,
    "password": PG_PASSWORD,
    "driver": "org.postgresql.Driver",
}


def create_spark() -> SparkSession:
    spark = (
        SparkSession.builder
        .appName("EnergieGoldLayer")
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


def write_to_postgres(df, table: str, mode: str = "append"):
    df.write.jdbc(url=JDBC_URL, table=table, mode=mode, properties=JDBC_PROPS)
    print(f"Gold: {df.count()} lignes → postgres:{table}")


def run(spark: SparkSession):
    print("Gold: lecture Silver...")
    df = spark.read.parquet(SILVER_PATH)
    df.cache()
    print(f"Gold: {df.count()} lignes Silver disponibles")

    # ─── Agrégation HORAIRE ──────────────────────────────────────────────────
    df_horaire = (
        df
        .withColumn(
            "heure_bucket",
            F.date_trunc("hour", F.col("event_time"))
        )
        .groupBy("compteur_id", "zone", "heure_bucket", "tranche_horaire")
        .agg(
            F.sum("consommation_kwh").alias("conso_totale_kwh"),
            F.avg("tension_v").alias("tension_moy_v"),
            F.avg("intensite_a").alias("intensite_moy_a"),
            F.max("puissance_w").alias("puissance_max_w"),
            F.count("*").alias("nb_mesures"),
            F.sum(F.col("anomalie").cast("int")).alias("nb_anomalies"),
        )
    )
    write_to_postgres(df_horaire, "conso_horaire")

    # ─── Agrégation JOURNALIERE ──────────────────────────────────────────────
    df_journalier = (
        df
        .groupBy("compteur_id", "zone", "date")
        .agg(
            F.sum("consommation_kwh").alias("conso_totale_kwh"),
            F.avg("tension_v").alias("tension_moy_v"),
            F.max("puissance_w").alias("puissance_max_w"),
            F.count("*").alias("nb_mesures"),
            F.sum(F.col("anomalie").cast("int")).alias("nb_anomalies"),
        )
    )
    write_to_postgres(df_journalier, "conso_journaliere")

    # ─── ANOMALIES détaillées ────────────────────────────────────────────────
    df_anomalies = (
        df
        .filter(F.col("anomalie") == True)
        .select(
            "compteur_id", "zone", "event_time",
            "consommation_kwh", "tension_v", "intensite_a",
            "puissance_w", "puissance_souscrite_kw", "qualite_signal"
        )
    )
    write_to_postgres(df_anomalies, "anomalies_detail")

    df.unpersist()
    print("Gold: pipeline terminé.")


if __name__ == "__main__":
    spark = create_spark()
    run(spark)
    spark.stop()
