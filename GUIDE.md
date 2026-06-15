# Guide de Démarrage — Linky Data Platform

Ce guide explique comment lancer le projet de A à Z sur une machine locale, depuis le clonage jusqu'à la vérification des données en base.

---

## Table des Matières

1. [Prérequis](#1-prérequis)
2. [Cloner le projet](#2-cloner-le-projet)
3. [Configurer les variables d'environnement](#3-configurer-les-variables-denvironnement)
4. [Phase 1 — Services core](#4-phase-1--services-core)
5. [Vérifier le flux Bronze](#5-vérifier-le-flux-bronze)
6. [Phase 2 — Spark et Airflow](#6-phase-2--spark-et-airflow)
7. [Initialiser la base Airflow](#7-initialiser-la-base-airflow)
8. [Démarrer Airflow](#8-démarrer-airflow)
9. [Déclencher le pipeline](#9-déclencher-le-pipeline)
10. [Vérifier Silver et Gold](#10-vérifier-silver-et-gold)
11. [Tester l'API FastAPI](#11-tester-lapi-fastapi)
12. [Connexion Power BI / pgAdmin](#12-connexion-power-bi--pgadmin)
13. [Arrêter le projet](#13-arrêter-le-projet)
14. [Résolution des problèmes courants](#14-résolution-des-problèmes-courants)

---

## 1. Prérequis

Avant de commencer, vérifiez que vous avez les outils suivants installés.

### Docker Desktop

Télécharger et installer : https://www.docker.com/products/docker-desktop

Vérifier l'installation :

```powershell
docker --version
docker compose version
```

Résultat attendu :

```
Docker version 24.x.x
Docker Compose version v2.x.x
```

> **Important** — Dans Docker Desktop, aller dans **Settings > Resources** et allouer au minimum :
> - RAM : **8 Go** (12 Go recommandés)
> - CPU : **4 cœurs**
> - Disque : **10 Go** d'espace libre

### Ports requis

Les ports suivants doivent être libres sur votre machine :

| Port | Service |
|------|---------|
| 5432 | PostgreSQL |
| 7077 | Spark Master |
| 8000 | FastAPI |
| 8080 | Kafka UI |
| 8082 | Airflow |
| 8090 | Spark UI |
| 9000 | MinIO API |
| 9001 | MinIO Console |
| 9092 | Kafka Broker |

Vérifier qu'un port est libre (exemple avec 9092) :

```powershell
netstat -ano | findstr :9092
```

Si une ligne apparaît, le port est occupé — arrêter le processus correspondant avant de continuer.

---

## 2. Cloner le projet

```powershell
git clone https://github.com/arezkihafid/linky-lakehouse.git
cd linky-lakehouse
```

Structure du projet après clonage :

```
linky-lakehouse/
├── docker-compose.yml
├── .env.example          ← modèle à copier
├── simulator/
├── ingestion/
├── processing/
├── airflow/
├── api/
├── db/
└── scripts/
```

---

## 3. Configurer les variables d'environnement

Le fichier `.env` contient tous les credentials. Il n'est **pas versionné** (dans `.gitignore`), vous devez le créer manuellement.

Créer le fichier `.env` à la racine du projet :

```powershell
# PowerShell
@"
# MinIO (stockage objet local)
MINIO_USER=minioadmin
MINIO_PASSWORD=minioadmin123

# PostgreSQL (base de données Gold layer)
POSTGRES_DB=energie
POSTGRES_USER=energie_user
POSTGRES_PASSWORD=energiepass

# Airflow
AIRFLOW_DB_PASSWORD=airflow_pass
AIRFLOW_FERNET_KEY=81HqDtbqAywKSOumSha3BhWNOdQ26slT6K0YnZfrQv4=
AIRFLOW_SECRET_KEY=energie_webserver_secret_2026
"@ | Out-File -FilePath .env -Encoding utf8
```

Vérifier le fichier créé :

```powershell
Get-Content .env
```

---

## 4. Phase 1 — Services core

Cette phase démarre les services essentiels : Kafka, MinIO, PostgreSQL, le simulateur Linky et l'API.

```powershell
docker compose up -d kafka kafka-ui minio minio-init postgres simulator bronze api
```

> La première exécution prend **5 à 10 minutes** car Docker télécharge les images.

### Vérifier que les services sont bien démarrés

```powershell
docker compose ps
```

Résultat attendu (tous les services doivent être `running` ou `exited 0` pour minio-init) :

```
NAME            STATUS
kafka           Up (healthy)
kafka-ui        Up
minio           Up (healthy)
minio-init      Exited (0)      ← normal, c'est un job one-shot
postgres        Up (healthy)
simulator       Up
bronze          Up
api             Up
```

### Vérifier les logs des services clés

```powershell
# Le simulateur envoie des mesures toutes les 5 secondes
docker logs simulator --tail 10

# Le Bronze layer reçoit et écrit dans MinIO
docker logs bronze --tail 10
```

Exemple de sortie du simulateur :

```
Sent: LKY-75001-0001 @ 2026-06-15T10:32:05Z — 0.2134 kWh, 231.2V
Sent: LKY-75001-0002 @ 2026-06-15T10:32:05Z — 0.1876 kWh, 229.8V
```

---

## 5. Vérifier le flux Bronze

Après ~30 secondes, les premières mesures doivent être écrites dans MinIO.

### Option A — Via l'interface MinIO

1. Ouvrir http://localhost:9001
2. Se connecter avec `minioadmin` / `minioadmin123`
3. Aller dans **Object Browser** → bucket `bronze`
4. Vous devez voir des dossiers `year=YYYY/month=MM/day=DD/hour=HH/`

### Option B — Via le script Python

```powershell
pip install minio
python scripts/verify_bronze.py
```

Sortie attendue :

```
Connexion MinIO OK
Objets dans bronze: 3 fichiers
Dernier fichier: bronze/year=2026/month=06/day=15/hour=10/abc123.json
Schema valide: compteur_id, zone, timestamp, consommation_kwh...
Compteurs uniques: 10
Anomalies détectées: 4
```

### Option C — Via Kafka UI

1. Ouvrir http://localhost:8080
2. Aller dans **Topics** → `linky-raw`
3. Cliquer sur **Messages** pour voir les mesures en temps réel

---

## 6. Phase 2 — Spark et Airflow

Une fois le flux Bronze confirmé, démarrer le cluster Spark.

```powershell
docker compose up -d spark-master spark-worker
```

Vérifier que Spark est opérationnel :

```powershell
docker compose ps spark-master spark-worker
```

Les deux services doivent être `Up`. Ouvrir http://localhost:8090 pour voir l'interface Spark — vous devez voir **1 worker actif**.

---

## 7. Initialiser la base Airflow

Cette étape crée la base de données Airflow dans PostgreSQL et crée le compte administrateur. Elle ne se fait **qu'une seule fois**.

### Étape 7a — Créer la base de données Airflow

```powershell
docker exec postgres psql --dbname "postgres" -U energie_user -c "CREATE DATABASE airflow;"
docker exec postgres psql --dbname "postgres" -U energie_user -c "CREATE USER airflow_user WITH PASSWORD 'airflow_pass';"
docker exec postgres psql --dbname "postgres" -U energie_user -c "GRANT ALL PRIVILEGES ON DATABASE airflow TO airflow_user;"
docker exec postgres psql --dbname "airflow" -U energie_user -c "GRANT ALL ON SCHEMA public TO airflow_user;"
docker exec postgres psql --dbname "airflow" -U energie_user -c "ALTER DATABASE airflow OWNER TO airflow_user;"
```

### Étape 7b — Lancer l'initialisation Airflow

```powershell
docker compose up airflow-init
```

> Cette commande s'exécute en **premier plan** et affiche les logs. Attendez le message :
> ```
> admin user created successfully
> ```
> puis le service se termine avec le code `Exited (0)`. C'est normal.

Si le message n'apparaît pas après 3 minutes, vérifier les logs :

```powershell
docker logs airflow-init --tail 30
```

---

## 8. Démarrer Airflow

```powershell
docker compose up -d airflow-webserver airflow-scheduler
```

Attendre ~1 minute que les services démarrent, puis vérifier :

```powershell
docker compose ps airflow-webserver airflow-scheduler
```

Les deux services doivent être `Up (healthy)`.

Ouvrir l'interface Airflow : http://localhost:8082

- Utilisateur : `admin`
- Mot de passe : `admin`

Dans l'onglet **DAGs**, vous devez voir `energie_pipeline` avec le statut actif.

---

## 9. Déclencher le pipeline

Le DAG est schedulé pour s'exécuter automatiquement toutes les heures (`0 * * * *`). Pour le déclencher manuellement maintenant :

### Option A — Via l'interface Airflow

1. Aller sur http://localhost:8082
2. Cliquer sur `energie_pipeline`
3. Cliquer sur le bouton **▶ Trigger DAG** (en haut à droite)
4. Confirmer

### Option B — Via la ligne de commande

```powershell
docker exec airflow-scheduler airflow dags trigger energie_pipeline
```

### Suivre l'avancement

Dans Airflow UI, cliquer sur le run en cours pour voir les tâches :

```
log_run_info ──► silver_processing ──► gold_aggregation
    ✅ ~1s           ✅ ~80s               ✅ ~75s
```

Ou via la commande :

```powershell
docker exec airflow-scheduler airflow dags list-runs --dag-id energie_pipeline
```

> **Durée totale estimée** : ~3 minutes pour un pipeline complet.

---

## 10. Vérifier Silver et Gold

### Vérifier la couche Silver (MinIO)

1. Ouvrir http://localhost:9001
2. Aller dans **Object Browser** → bucket `silver`
3. Vous devez voir des fichiers Parquet partitionnés par date

### Vérifier la couche Gold (PostgreSQL)

```powershell
# Nombre de lignes dans chaque table Gold
docker exec postgres psql -U energie_user -d energie -c "
SELECT
  (SELECT COUNT(*) FROM conso_horaire)     AS nb_conso_horaire,
  (SELECT COUNT(*) FROM conso_journaliere) AS nb_conso_journaliere,
  (SELECT COUNT(*) FROM anomalies_detail)  AS nb_anomalies;"
```

Résultat attendu après un premier run :

```
 nb_conso_horaire | nb_conso_journaliere | nb_anomalies
------------------+----------------------+--------------
               20 |                   10 |           94
```

Consulter la vue dashboard :

```powershell
docker exec postgres psql -U energie_user -d energie -c "SELECT * FROM v_dashboard_quotidien;"
```

---

## 11. Tester l'API FastAPI

L'API est accessible sur http://localhost:8000

### Documentation interactive

Ouvrir http://localhost:8000/docs dans un navigateur — l'interface Swagger vous permet de tester chaque endpoint.

### Tests via PowerShell

```powershell
# Santé de l'API
Invoke-RestMethod http://localhost:8000/health

# Liste des compteurs actifs
Invoke-RestMethod http://localhost:8000/compteurs

# Historique horaire d'un compteur
Invoke-RestMethod "http://localhost:8000/consommation/LKY-78000-0001"

# Historique journalier
Invoke-RestMethod "http://localhost:8000/consommation/LKY-78000-0001/journalier"

# Statistiques par zone
Invoke-RestMethod http://localhost:8000/stats/zones

# Anomalies détectées
Invoke-RestMethod "http://localhost:8000/anomalies?limit=10"

# Vue dashboard
Invoke-RestMethod http://localhost:8000/dashboard
```

### Tests via curl (Git Bash ou WSL)

```bash
curl -s http://localhost:8000/health | python -m json.tool
curl -s http://localhost:8000/compteurs | python -m json.tool
curl -s "http://localhost:8000/anomalies?limit=5" | python -m json.tool
```

---

## 12. Connexion Power BI / pgAdmin

### Power BI Desktop

1. Ouvrir Power BI Desktop
2. **Obtenir des données** → **Base de données** → **Base de données PostgreSQL**
3. Renseigner :
   - Serveur : `localhost`
   - Base de données : `energie`
4. Cliquer sur **OK**, puis entrer :
   - Nom d'utilisateur : `energie_user`
   - Mot de passe : `energiepass`
5. Sélectionner les tables :
   - `v_dashboard_quotidien` → vue synthétique par zone/jour
   - `conso_horaire` → courbe de charge
   - `conso_journaliere` → tendance journalière
   - `anomalies_detail` → carte des anomalies

> Si le connecteur PostgreSQL n'est pas installé, télécharger le driver Npgsql depuis le site officiel Power BI.

### pgAdmin 4

1. Ouvrir pgAdmin 4
2. **Add New Server** → onglet **General** : nom `Linky Local`
3. Onglet **Connection** :
   - Host : `localhost`
   - Port : `5432`
   - Maintenance database : `energie`
   - Username : `energie_user`
   - Password : `energiepass`
4. Cliquer **Save**

---

## 13. Arrêter le projet

### Arrêt simple (données conservées)

```powershell
docker compose down
```

Les volumes Docker (données PostgreSQL, MinIO) sont conservés. Au prochain `docker compose up`, les données sont toujours là.

### Redémarrage rapide

```powershell
# Redémarrer tous les services
docker compose up -d kafka kafka-ui minio postgres simulator bronze api spark-master spark-worker airflow-webserver airflow-scheduler
```

> Après un redémarrage, Airflow et Spark reprennent normalement — pas besoin de relancer `airflow-init`.

### Reset complet (tout effacer)

```powershell
# Supprime les containers ET les volumes (données perdues)
docker compose down -v
```

Après un reset complet, reprendre depuis l'**étape 4** (les étapes 7a et 7b devront être refaites).

---

## 14. Résolution des problèmes courants

### Kafka ne démarre pas

**Symptôme** : `docker compose ps` montre kafka en état `Restarting`

**Solution** :

```powershell
docker compose down -v
docker compose up -d kafka
docker logs kafka --tail 20
```

Si l'erreur mentionne `CLUSTER_ID`, le volume est corrompu. Le `down -v` suffit à le réinitialiser.

---

### Le Bronze layer n'écrit rien dans MinIO

**Symptôme** : bucket `bronze` vide après 2 minutes

**Vérifier** :

```powershell
docker logs bronze --tail 20
docker logs simulator --tail 10
```

**Cause probable** : Kafka n'est pas encore prêt quand bronze démarre.

**Solution** : Redémarrer bronze après que Kafka soit healthy :

```powershell
docker compose restart bronze
```

---

### Le Silver job échoue dans Airflow

**Symptôme** : tâche `silver_processing` rouge dans Airflow

**Vérifier les logs** :

```powershell
# Logs du scheduler Airflow
docker logs airflow-scheduler --tail 50

# Ou dans l'interface Airflow : cliquer sur la tâche rouge → "Log"
```

**Cause probable** : bucket Bronze vide (pas encore de données).

**Solution** : Attendre ~5 minutes après le démarrage de la Phase 1 pour que des fichiers Bronze existent, puis retrigguer le DAG.

---

### Airflow init bloqué ou en erreur

**Symptôme** : `airflow-init` ne se termine pas ou affiche une erreur de connexion PostgreSQL

**Solution** : Vérifier que la base airflow existe dans PostgreSQL :

```powershell
docker exec postgres psql --dbname "postgres" -U energie_user -c "\l"
```

Si la base `airflow` n'apparaît pas, relancer les commandes de l'**étape 7a**.

---

### pgAdmin — authentification refusée

**Symptôme** : `FATAL: password authentication failed for user 'energie_user'`

**Solution** : Utiliser le mot de passe `energiepass` (sans underscore).

Si le problème persiste, réinitialiser le mot de passe :

```powershell
docker exec postgres psql --dbname "postgres" -U energie_user -c "ALTER USER energie_user WITH PASSWORD 'energiepass';"
```

---

### Port déjà utilisé

**Symptôme** : `bind: address already in use` lors du `docker compose up`

**Solution** : Identifier et tuer le processus qui utilise le port :

```powershell
# Exemple pour le port 5432
netstat -ano | findstr :5432
# Récupérer le PID (dernière colonne) et tuer le processus
taskkill /PID <PID> /F
```

---

### Spark Worker ne se connecte pas au Master

**Symptôme** : http://localhost:8090 montre 0 workers actifs

**Solution** :

```powershell
docker compose restart spark-worker
# Attendre 15 secondes puis vérifier
docker logs spark-worker --tail 10
```

---

## Récapitulatif des URLs et Credentials

| Service | URL | Login | Mot de passe |
|---------|-----|-------|--------------|
| Airflow | http://localhost:8082 | admin | admin |
| Kafka UI | http://localhost:8080 | — | — |
| MinIO Console | http://localhost:9001 | minioadmin | minioadmin123 |
| Spark Master UI | http://localhost:8090 | — | — |
| FastAPI Docs | http://localhost:8000/docs | — | — |
| PostgreSQL | localhost:5432 | energie_user | energiepass |
