"""
Script de vérification du flux Kafka → Bronze (MinIO)
Usage :  python scripts/verify_bronze.py
Prérequis : pip install minio
"""
import json
import sys
import os
from datetime import datetime, timezone
from minio import Minio

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "localhost:9000")
MINIO_USER     = os.getenv("MINIO_USER",     "minioadmin")
MINIO_PASSWORD = os.getenv("MINIO_PASSWORD", "minioadmin123")
BUCKET         = "bronze"


def check_minio_connection(client: Minio) -> bool:
    try:
        client.list_buckets()
        print("[OK]  Connexion MinIO établie")
        return True
    except Exception as e:
        print(f"[ERR] MinIO inaccessible : {e}")
        print("      → Vérifiez que docker compose est bien démarré")
        return False


def check_bucket_exists(client: Minio) -> bool:
    exists = client.bucket_exists(BUCKET)
    if exists:
        print(f"[OK]  Bucket '{BUCKET}' présent")
    else:
        print(f"[ERR] Bucket '{BUCKET}' introuvable — Bronze layer n'a pas encore écrit")
    return exists


def list_objects(client: Minio) -> list:
    objects = list(client.list_objects(BUCKET, recursive=True))
    print(f"\n[INFO] {len(objects)} fichier(s) dans le bucket '{BUCKET}'")
    for obj in objects[:10]:
        print(f"       • {obj.object_name}  ({obj.size} bytes)")
    if len(objects) > 10:
        print(f"       ... et {len(objects) - 10} autres")
    return objects


def sample_record(client: Minio, objects: list):
    if not objects:
        print("\n[WARN] Aucun fichier — le simulateur a-t-il démarré ?")
        return

    latest = sorted(objects, key=lambda o: o.last_modified, reverse=True)[0]
    print(f"\n[INFO] Lecture du fichier le plus récent : {latest.object_name}")

    response = client.get_object(BUCKET, latest.object_name)
    content  = response.read().decode("utf-8")
    response.close()

    lines = [l for l in content.strip().split("\n") if l]
    print(f"[INFO] {len(lines)} mesure(s) dans ce fichier\n")

    print("─" * 60)
    print("Exemple de mesure (première ligne) :")
    print("─" * 60)
    record = json.loads(lines[0])
    for k, v in record.items():
        print(f"  {k:<28} : {v}")
    print("─" * 60)

    # Vérifications de structure
    required_keys = [
        "compteur_id", "timestamp", "consommation_kwh",
        "tension_v", "intensite_a", "puissance_w", "anomalie",
    ]
    missing = [k for k in required_keys if k not in record]
    if missing:
        print(f"\n[WARN] Champs manquants : {missing}")
    else:
        print("\n[OK]  Tous les champs requis sont présents")

    # Stats rapides
    all_records = [json.loads(l) for l in lines]
    compteurs   = {r["compteur_id"] for r in all_records}
    anomalies   = sum(1 for r in all_records if r.get("anomalie"))
    print(f"\n[STATS] Compteurs uniques dans ce fichier : {len(compteurs)}")
    print(f"[STATS] Anomalies détectées : {anomalies}/{len(all_records)}")


def main():
    print("=" * 60)
    print("  Vérification flux Kafka → Bronze (MinIO)")
    print(f"  {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S')} UTC")
    print("=" * 60 + "\n")

    client = Minio(MINIO_ENDPOINT, MINIO_USER, MINIO_PASSWORD, secure=False)

    if not check_minio_connection(client):
        sys.exit(1)
    if not check_bucket_exists(client):
        sys.exit(1)

    objects = list_objects(client)
    sample_record(client, objects)

    print("\n[OK]  Flux Kafka → Bronze fonctionnel ✓")


if __name__ == "__main__":
    main()
