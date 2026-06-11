import os
import json
import time
import random
import logging
from datetime import datetime, timezone
from kafka import KafkaProducer

logging.basicConfig(level=logging.INFO, format="%(asctime)s [SIMULATOR] %(message)s")
logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "linky-raw")
NB_COMPTEURS = int(os.getenv("NB_COMPTEURS", "10"))
INTERVAL_SECONDS = float(os.getenv("INTERVAL_SECONDS", "5"))

# Codes postaux simulés (quartiers Paris / banlieue)
ZONES = ["75001", "75011", "75018", "92100", "93200", "94000", "77000", "78000"]

COMPTEURS = [
    {
        "id": f"LKY-{random.choice(ZONES)}-{str(i).zfill(4)}",
        "puissance_souscrite_kw": random.choice([3, 6, 9, 12]),
        "zone": random.choice(ZONES),
    }
    for i in range(NB_COMPTEURS)
]


def generer_mesure(compteur: dict) -> dict:
    """Génère une mesure réaliste pour un compteur Linky."""
    heure = datetime.now(timezone.utc).hour
    # Consommation plus forte le matin (7h-9h) et le soir (18h-22h)
    if 7 <= heure <= 9 or 18 <= heure <= 22:
        base_conso = random.uniform(0.3, 0.9)
    elif 0 <= heure <= 5:
        base_conso = random.uniform(0.05, 0.2)
    else:
        base_conso = random.uniform(0.1, 0.5)

    # Injection d'anomalies (~2% des mesures)
    anomalie = random.random() < 0.02
    if anomalie:
        tension = random.choice([random.uniform(180, 195), random.uniform(245, 260)])
        consommation = random.uniform(1.5, 3.0)
    else:
        tension = random.uniform(225, 235)
        consommation = base_conso

    intensite = round(consommation * 1000 / tension, 2)
    puissance = round(tension * intensite, 1)

    return {
        "compteur_id": compteur["id"],
        "zone": compteur["zone"],
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "consommation_kwh": round(consommation, 4),
        "tension_v": round(tension, 2),
        "intensite_a": intensite,
        "puissance_w": puissance,
        "puissance_souscrite_kw": compteur["puissance_souscrite_kw"],
        "qualite_signal": random.choices(
            ["GOOD", "DEGRADED", "LOST"], weights=[90, 8, 2]
        )[0],
        "anomalie": anomalie,
    }


def create_producer() -> KafkaProducer:
    retries = 10
    for attempt in range(retries):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8"),
                acks="all",
            )
            logger.info("Connecté à Kafka: %s", KAFKA_BOOTSTRAP_SERVERS)
            return producer
        except Exception as e:
            logger.warning("Tentative %d/%d - Kafka non disponible: %s", attempt + 1, retries, e)
            time.sleep(5)
    raise RuntimeError("Impossible de se connecter à Kafka après %d tentatives" % retries)


def main():
    logger.info("Démarrage simulateur - %d compteurs, intervalle %ss", NB_COMPTEURS, INTERVAL_SECONDS)
    producer = create_producer()

    total_envoyes = 0
    while True:
        for compteur in COMPTEURS:
            mesure = generer_mesure(compteur)
            producer.send(
                KAFKA_TOPIC,
                key=mesure["compteur_id"],
                value=mesure,
            )
            total_envoyes += 1

        producer.flush()
        logger.info("Envoyé %d mesures (total: %d)", NB_COMPTEURS, total_envoyes)
        time.sleep(INTERVAL_SECONDS)


if __name__ == "__main__":
    main()
