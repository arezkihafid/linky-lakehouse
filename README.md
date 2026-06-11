# Projet Big Data — Compteurs Linky (ENEDIS)

Pipeline de données complet pour la collecte, le traitement et l'exposition des mesures des compteurs communicants Linky, déployé entièrement en local avec Docker Compose.

---

## Contexte

Simuler l'infrastructure data d'un opérateur énergétique (type ENEDIS) qui :
- Collecte en temps réel les mesures de **10 compteurs Linky** (consommation, tension, intensité, puissance)
- Détecte les **anomalies électriques** (surtensions, sous-tensions, surconsommations)
- Expose les données agrégées via une **API REST** et des **dashboards Power BI**

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│                        COUCHE INGESTION                             │
│                                                                     │
│  [Simulateur Linky] ──MQTT/Kafka──► [Apache Kafka]                  │
│   10 compteurs                       topic: linky-raw               │
│   1 mesure / 5s                                                     │
└─────────────────────────────┬───────────────────────────────────────┘
                              │
┌─────────────────────────────▼───────────────────────────────────────┐
│                      COUCHE BRONZE (Raw)                            │
│                                                                     │
│  [Kafka Consumer] ──batch 100 msgs──► [MinIO / bucket: bronze]      │
│                                        NDJSON partitionné           │
│                                        year/month/day/hour          │
└─────────────────────────────┬───────────────────────────────────────┘
                              │ (Airflow — toutes les heures)
┌─────────────────────────────▼───────────────────────────────────────┐
│                      COUCHE SILVER (Cleaned)                        │
│                                                                     │
│  [Apache Spark] ──lecture Bronze──► Nettoyage + Validation          │
│                                     Déduplication                   │
│                                     Enrichissement (tranches)       │
│                                  ──► [MinIO / bucket: silver]       │
│                                        Parquet partitionné par date │
└─────────────────────────────┬───────────────────────────────────────┘
                              │ (Airflow — après Silver)
┌─────────────────────────────▼───────────────────────────────────────┐
│                       COUCHE GOLD (Business)                        │
│                                                                     │
│  [Apache Spark] ──lecture Silver──► Agrégations horaires            │
│                                     Agrégations journalières        │
│                                     Détail anomalies                │
│                                  ──► [PostgreSQL + TimescaleDB]     │
└──────────────┬──────────────────────────────┬───────────────────────┘
               │                              │
┌──────────────▼────────────┐  ┌──────────────▼────────────────────┐
│      FastAPI (REST)       │  │        Power BI Desktop            │
│  GET /compteurs           │  │  Connecteur PostgreSQL             │
│  GET /consommation/{id}   │  │  Table: v_dashboard_quotidien      │
│  GET /anomalies           │  │  Table: conso_horaire              │
│  GET /stats/zones         │  │  Table: conso_journaliere          │
│  GET /dashboard           │  └────────────────────────────────────┘
└───────────────────────────┘

               [Apache Airflow] — Orchestration du pipeline Silver + Gold
               [Apache Spark Cluster] — Master + Worker
```

---

## Stack Technologique

| Composant | Technologie | Version | Rôle |
|-----------|-------------|---------|------|
| Message Broker | Apache Kafka (Confluent) | 7.6.0 | Ingestion temps réel |
| Monitoring Kafka | Kafka UI (Provectus) | latest | Visualisation topics/messages |
| Data Lake | MinIO | latest | Stockage Bronze + Silver (S3-compatible) |
| Processing | Apache Spark | 3.5.1 | Nettoyage + agrégation (Silver/Gold) |
| Data Warehouse | PostgreSQL + TimescaleDB | PG 16 | Stockage séries temporelles (Gold) |
| Orchestration | Apache Airflow | 2.9.1 | Scheduling pipeline (toutes les heures) |
| API | FastAPI + Uvicorn | 0.111 | Exposition REST des données Gold |
| Infra locale | Docker + Docker Compose | v2+ | Déploiement de tous les services |

---

## Prérequis

- **Docker Desktop** ≥ 4.x (avec Docker Compose v2)
- **RAM disponible** : 8 Go minimum (12 Go recommandés pour Spark + Airflow)
- **Espace disque** : 10 Go minimum
- **Ports libres** : 5432, 7077, 8000, 8080, 8082, 8090, 9000, 9001, 9092

---

## Structure du Projet

```
energie-project/
│
├── docker-compose.yml          # Infrastructure complète (11 services)
├── .env                        # Credentials et variables d'environnement
├── README.md                   # Ce fichier
│
├── simulator/                  # Simulateur de compteurs Linky
│   ├── Dockerfile
│   ├── requirements.txt
│   └── simulator.py            # Génère 10 compteurs → Kafka (1 mesure/5s)
│
├── ingestion/                  # Bronze Layer
│   ├── Dockerfile
│   ├── requirements.txt
│   └── kafka_to_minio.py       # Kafka Consumer → MinIO (NDJSON batché)
│
├── processing/
│   ├── silver/
│   │   └── spark_silver.py     # Bronze → Silver (nettoyage, Parquet)
│   └── gold/
│       └── spark_gold.py       # Silver → Gold (agrégations → PostgreSQL)
│
├── airflow/
│   ├── Dockerfile              # Image Airflow custom (Java + PySpark)
│   └── dags/
│       └── energie_pipeline.py # DAG : Silver + Gold, schedule horaire
│
├── api/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── main.py                 # FastAPI — 6 endpoints REST
│
├── db/
│   ├── create_airflow_db.sh    # Init base Airflow dans PostgreSQL
│   └── init.sql                # Schema TimescaleDB + vue Power BI
│
└── scripts/
    └── verify_bronze.py        # Script de vérification flux Kafka→MinIO
```

---

## Démarrage Rapide

### Phase 1 — Services Core (Kafka + MinIO + Bronze)

```bash
docker compose up -d kafka kafka-ui minio minio-init postgres simulator bronze api
```

Vérifier que le flux fonctionne (~30 secondes après le démarrage) :

```bash
# Option 1 : via script de vérification
pip install minio
python scripts/verify_bronze.py

# Option 2 : via PowerShell
docker exec postgres psql -U energie_user -d energie -c "\dt"
```

### Phase 2 — Spark + Airflow (Pipeline complet)

```bash
# Démarrer le cluster Spark
docker compose up -d spark-master spark-worker

# Initialiser Airflow (migration DB + création admin)
docker compose up -d airflow-init
# Attendre ~2 minutes que airflow-init termine (état Exited 0)

# Démarrer Airflow
docker compose up -d airflow-webserver airflow-scheduler
```

### Déclencher le pipeline manuellement

```bash
docker exec airflow-scheduler airflow dags trigger energie_pipeline
```

---

## Interfaces Disponibles

| Service | URL | Credentials |
|---------|-----|-------------|
| **Airflow UI** | http://localhost:8082 | admin / admin |
| **Kafka UI** | http://localhost:8080 | — |
| **MinIO Console** | http://localhost:9001 | minioadmin / minioadmin123 |
| **Spark Master UI** | http://localhost:8090 | — |
| **FastAPI Docs** | http://localhost:8000/docs | — |
| **FastAPI Redoc** | http://localhost:8000/redoc | — |

---

## Credentials

| Service | Utilisateur | Mot de passe |
|---------|-------------|--------------|
| MinIO | minioadmin | minioadmin123 |
| PostgreSQL | energie_user | energiepass |
| Airflow | admin | admin |

---

## Pipeline de Données — Détail

### Simulateur (`simulator/simulator.py`)

Génère des mesures réalistes pour 10 compteurs Linky virtuels :

```json
{
  "compteur_id": "LKY-78000-0001",
  "zone": "75018",
  "timestamp": "2026-06-10T15:30:12Z",
  "consommation_kwh": 0.2467,
  "tension_v": 231.08,
  "intensite_a": 1.07,
  "puissance_w": 247.3,
  "puissance_souscrite_kw": 9,
  "qualite_signal": "GOOD",
  "anomalie": false
}
```

- **Courbe de charge réaliste** : pics matin (7h-9h) et soir (18h-22h)
- **Anomalies simulées** : ~2% des mesures (surtension >245V ou sous-tension <195V)
- **Envoi toutes les 5 secondes** → topic Kafka `linky-raw`

### Bronze Layer (`ingestion/kafka_to_minio.py`)

- Consomme le topic `linky-raw` depuis Kafka
- Accumule les mesures par **batch de 100** ou toutes les **30 secondes**
- Écrit en **NDJSON** (1 mesure par ligne) dans MinIO
- Partitionnement : `bronze/year=YYYY/month=MM/day=DD/hour=HH/<uuid>.json`

### Silver Layer (`processing/silver/spark_silver.py`)

Transformations appliquées par Spark :

| Étape | Description |
|-------|-------------|
| Cast timestamp | String ISO → TimestampType |
| Validation physique | tension ∈ [100V, 300V], conso ≥ 0, intensité ≥ 0 |
| Déduplication | Sur `(compteur_id, event_time)` |
| Enrichissement | Ajout colonne `tranche_horaire` (matin_pointe / soir_pointe / nuit_creuse / journee_normale) |
| Stockage | Parquet partitionné par `date` dans `silver/` |

### Gold Layer (`processing/gold/spark_gold.py`)

Trois tables créées dans PostgreSQL TimescaleDB :

| Table | Description |
|-------|-------------|
| `conso_horaire` | Agrégation par heure et compteur (somme kWh, tension moy, puissance max, nb anomalies) |
| `conso_journaliere` | Agrégation par jour et compteur |
| `anomalies_detail` | Enregistrement détaillé de chaque mesure anormale |

---

## DAG Airflow (`airflow/dags/energie_pipeline.py`)

```
log_run_info ──► silver_processing ──► gold_aggregation
```

| Paramètre | Valeur |
|-----------|--------|
| Schedule | `0 * * * *` (toutes les heures) |
| Catchup | Non |
| Max active runs | 1 |
| Retries | 2 (délai 5 min) |
| Spark Master | spark://spark-master:7077 |

---

## API FastAPI — Endpoints

Base URL : `http://localhost:8000`

| Méthode | Endpoint | Paramètres | Description |
|---------|----------|------------|-------------|
| GET | `/health` | — | Statut de l'API |
| GET | `/compteurs` | — | Liste des 10 compteurs actifs (30 derniers jours) |
| GET | `/consommation/{id}` | `date_debut`, `date_fin`, `limit` | Historique horaire d'un compteur |
| GET | `/consommation/{id}/journalier` | `nb_jours` | Historique journalier d'un compteur |
| GET | `/stats/zones` | `nb_jours` | Consommation agrégée par zone géographique |
| GET | `/anomalies` | `limit`, `zone`, `compteur_id` | Anomalies détectées (filtrables) |
| GET | `/dashboard` | `nb_jours` | Vue quotidienne pour Power BI |

### Exemples

```bash
# Consommation d'un compteur sur 7 jours
curl http://localhost:8000/consommation/LKY-78000-0001

# Anomalies de la zone 94000
curl "http://localhost:8000/anomalies?zone=94000&limit=20"

# Statistiques par zone sur 30 jours
curl http://localhost:8000/stats/zones

# Vue Power BI
curl http://localhost:8000/dashboard
```

---

## Connexion Power BI Desktop

1. **Obtenir des données** → **Base de données** → **PostgreSQL**
2. Serveur : `localhost`
3. Base de données : `energie`
4. Mode de connectivité : `Import` (ou DirectQuery pour temps réel)
5. Utilisateur : `energie_user` | Mot de passe : `energiepass`

**Tables recommandées pour les dashboards :**

| Table / Vue | Usage |
|-------------|-------|
| `v_dashboard_quotidien` | Vue synthétique par zone et par jour |
| `conso_horaire` | Courbe de charge horaire par compteur |
| `conso_journaliere` | Évolution journalière de la consommation |
| `anomalies_detail` | Carte des anomalies géographiques |

---

## Connexion pgAdmin 4

| Champ | Valeur |
|-------|--------|
| Host | `localhost` |
| Port | `5432` |
| Maintenance database | `energie` |
| Username | `energie_user` |
| Password | `energiepass` |

---

## Commandes Utiles

### Vérification des services

```bash
# État de tous les containers
docker compose ps

# Logs du simulateur (mesures envoyées)
docker logs simulator --tail 20

# Logs du Bronze layer (fichiers écrits dans MinIO)
docker logs bronze --tail 20

# Logs du scheduler Airflow
docker logs airflow-scheduler --tail 50
```

### Requêtes PostgreSQL directes

```bash
# Vue dashboard Power BI
docker exec postgres psql -U energie_user -d energie -c "SELECT * FROM v_dashboard_quotidien;"

# Top 5 compteurs par consommation
docker exec postgres psql -U energie_user -d energie -c "
SELECT compteur_id, zone, SUM(conso_totale_kwh) AS total_kwh
FROM conso_journaliere
GROUP BY compteur_id, zone
ORDER BY total_kwh DESC
LIMIT 5;"

# Anomalies des dernières 24h
docker exec postgres psql -U energie_user -d energie -c "
SELECT compteur_id, zone, event_time, tension_v, qualite_signal
FROM anomalies_detail
ORDER BY event_time DESC
LIMIT 20;"

# Taux d'anomalie par zone
docker exec postgres psql -U energie_user -d energie -c "
SELECT zone,
       SUM(nb_anomalies) AS anomalies,
       SUM(nb_mesures) AS mesures,
       ROUND(SUM(nb_anomalies)::numeric / SUM(nb_mesures) * 100, 2) AS taux_pct
FROM conso_horaire
GROUP BY zone
ORDER BY taux_pct DESC;"
```

### Gestion du pipeline Airflow

```bash
# Voir les DAGs disponibles
docker exec airflow-scheduler airflow dags list

# Déclencher le pipeline manuellement
docker exec airflow-scheduler airflow dags trigger energie_pipeline

# Voir l'état du dernier run
docker exec airflow-scheduler airflow dags list-runs --dag-id energie_pipeline

# Voir l'état des tasks d'un run
docker exec airflow-scheduler airflow tasks states-for-dag-run energie_pipeline <run_id>
```

### Arrêt et nettoyage

```bash
# Arrêter tous les services (données préservées)
docker compose down

# Arrêter et supprimer toutes les données (reset complet)
docker compose down -v
```

---

## Schéma de la Base de Données (Gold Layer)

```sql
-- Consommation horaire (TimescaleDB Hypertable)
conso_horaire (
    compteur_id          TEXT,
    zone                 TEXT,
    heure_bucket         TIMESTAMPTZ,   -- partition temporelle
    tranche_horaire      TEXT,          -- matin_pointe / soir_pointe / ...
    conso_totale_kwh     DOUBLE,
    tension_moy_v        DOUBLE,
    intensite_moy_a      DOUBLE,
    puissance_max_w      DOUBLE,
    nb_mesures           BIGINT,
    nb_anomalies         BIGINT
)

-- Consommation journalière
conso_journaliere (
    compteur_id          TEXT,
    zone                 TEXT,
    date                 DATE,
    conso_totale_kwh     DOUBLE,
    tension_moy_v        DOUBLE,
    puissance_max_w      DOUBLE,
    nb_mesures           BIGINT,
    nb_anomalies         BIGINT
)

-- Anomalies détaillées (TimescaleDB Hypertable)
anomalies_detail (
    id                   BIGSERIAL,
    compteur_id          TEXT,
    zone                 TEXT,
    event_time           TIMESTAMPTZ,
    consommation_kwh     DOUBLE,
    tension_v            DOUBLE,        -- hors plage [195V-245V]
    intensite_a          DOUBLE,
    puissance_w          DOUBLE,
    puissance_souscrite_kw DOUBLE,
    qualite_signal       TEXT           -- GOOD / DEGRADED / LOST
)

-- Vue synthétique pour Power BI
v_dashboard_quotidien (
    date, zone, nb_compteurs,
    conso_totale_kwh, conso_moy_par_compteur,
    total_anomalies, taux_anomalies_pct
)
```

---

## Troubleshooting

| Problème | Cause | Solution |
|----------|-------|----------|
| Kafka ne démarre pas | Volume corrompu | `docker compose down -v && docker compose up -d kafka` |
| MinIO inaccessible | Port 9000 occupé | Vérifier `netstat -ano \| findstr 9000` |
| Silver job échoue | Bucket bronze vide | Attendre que le Bronze layer ait écrit des fichiers |
| Gold job échoue | Silver vide | Relancer après Silver success |
| Airflow init bloqué | DB airflow manquante | `docker exec postgres psql -U energie_user -d postgres -c "CREATE DATABASE airflow;"` |
| pgAdmin refusé | Mauvais mot de passe | Utiliser `energiepass` (sans underscore) |

---

## Variables d'Environnement (`.env`)

```env
# MinIO
MINIO_USER=minioadmin
MINIO_PASSWORD=minioadmin123

# PostgreSQL
POSTGRES_DB=energie
POSTGRES_USER=energie_user
POSTGRES_PASSWORD=energiepass

# Airflow
AIRFLOW_DB_PASSWORD=airflow_pass
AIRFLOW_FERNET_KEY=81HqDtbqAywKSOumSha3BhWNOdQ26slT6K0YnZfrQv4=
AIRFLOW_SECRET_KEY=energie_webserver_secret_2026
```

---

## Évolutions Possibles

- **Streaming Silver** : Remplacer le batch Spark par **Spark Structured Streaming** pour un traitement en quasi temps réel
- **Alerting** : Ajouter un DAG Airflow qui envoie des alertes (email/Slack) quand `taux_anomalies > 5%`
- **ML** : Intégrer un modèle de détection d'anomalies (Isolation Forest) dans le pipeline Silver
- **Multi-zones** : Scaler à des milliers de compteurs avec partitionnement Kafka par zone
- **Cloud** : Remplacer MinIO par S3, PostgreSQL par Redshift, Spark par EMR, Airflow par MWAA
