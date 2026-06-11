#!/bin/bash
# Crée la base de données et l'utilisateur pour Airflow
set -e

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "postgres" <<-EOSQL
    CREATE DATABASE airflow;
    CREATE USER airflow_user WITH PASSWORD '${AIRFLOW_DB_PASSWORD:-airflow_pass}';
    GRANT ALL PRIVILEGES ON DATABASE airflow TO airflow_user;
EOSQL

echo "Base de données 'airflow' créée."
