"""
Bronze Layer — Kafka Consumer → MinIO (raw JSON)
Stockage partitionné : bronze/year=YYYY/month=MM/day=DD/hour=HH/<uuid>.json
"""
import os
import json
import uuid
import logging
import time
from datetime import datetime, timezone
from kafka import KafkaConsumer
from minio import Minio
from minio.error import S3Error
import io

logging.basicConfig(level=logging.INFO, format="%(asctime)s [BRONZE] %(message)s")
logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "linky-raw")
KAFKA_GROUP_ID = os.getenv("KAFKA_GROUP_ID", "bronze-consumer")

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "localhost:9000")
MINIO_USER = os.getenv("MINIO_USER", "minioadmin")
MINIO_PASSWORD = os.getenv("MINIO_PASSWORD", "minioadmin123")
MINIO_BUCKET = os.getenv("MINIO_BUCKET", "bronze")

# Batch : flush toutes les N mesures ou toutes les X secondes
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "100"))
BATCH_TIMEOUT_SECONDS = int(os.getenv("BATCH_TIMEOUT_SECONDS", "30"))


def create_consumer() -> KafkaConsumer:
    for attempt in range(10):
        try:
            consumer = KafkaConsumer(
                KAFKA_TOPIC,
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                group_id=KAFKA_GROUP_ID,
                auto_offset_reset="earliest",
                enable_auto_commit=True,
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
                consumer_timeout_ms=BATCH_TIMEOUT_SECONDS * 1000,
            )
            logger.info("Consumer Kafka connecté sur topic '%s'", KAFKA_TOPIC)
            return consumer
        except Exception as e:
            logger.warning("Tentative %d/10 - Kafka indisponible: %s", attempt + 1, e)
            time.sleep(5)
    raise RuntimeError("Impossible de se connecter à Kafka")


def create_minio_client() -> Minio:
    client = Minio(
        MINIO_ENDPOINT,
        access_key=MINIO_USER,
        secret_key=MINIO_PASSWORD,
        secure=False,
    )
    return client


def build_object_key(records: list) -> str:
    """Construit la clé S3 partitionnée par date/heure."""
    now = datetime.now(timezone.utc)
    partition = (
        f"year={now.year}/month={now.month:02d}/"
        f"day={now.day:02d}/hour={now.hour:02d}"
    )
    filename = f"{uuid.uuid4()}.json"
    return f"{partition}/{filename}"


def flush_to_minio(client: Minio, records: list):
    if not records:
        return

    # NDJSON (newline-delimited JSON) - 1 record par ligne
    payload = "\n".join(json.dumps(r) for r in records)
    data = payload.encode("utf-8")
    key = build_object_key(records)

    client.put_object(
        MINIO_BUCKET,
        key,
        data=io.BytesIO(data),
        length=len(data),
        content_type="application/x-ndjson",
    )
    logger.info("Bronze: %d mesures → minio://%s/%s", len(records), MINIO_BUCKET, key)


def main():
    logger.info("Démarrage Bronze Layer (batch_size=%d, timeout=%ds)", BATCH_SIZE, BATCH_TIMEOUT_SECONDS)

    minio_client = create_minio_client()
    consumer = create_consumer()

    buffer = []
    last_flush = time.time()

    try:
        while True:
            try:
                for message in consumer:
                    buffer.append(message.value)

                    elapsed = time.time() - last_flush
                    if len(buffer) >= BATCH_SIZE or elapsed >= BATCH_TIMEOUT_SECONDS:
                        flush_to_minio(minio_client, buffer)
                        buffer = []
                        last_flush = time.time()

            except StopIteration:
                # consumer_timeout_ms atteint
                if buffer:
                    flush_to_minio(minio_client, buffer)
                    buffer = []
                    last_flush = time.time()

    except KeyboardInterrupt:
        logger.info("Arrêt Bronze Layer")
        if buffer:
            flush_to_minio(minio_client, buffer)
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
