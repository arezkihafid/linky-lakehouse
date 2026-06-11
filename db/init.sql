-- Extension TimescaleDB pour les séries temporelles
CREATE EXTENSION IF NOT EXISTS timescaledb;

-- ─────────────────────────────────────────
-- Table : consommation HORAIRE (Gold)
-- ─────────────────────────────────────────
CREATE TABLE IF NOT EXISTS conso_horaire (
    compteur_id          TEXT        NOT NULL,
    zone                 TEXT,
    heure_bucket         TIMESTAMPTZ NOT NULL,
    tranche_horaire      TEXT,
    conso_totale_kwh     DOUBLE PRECISION,
    tension_moy_v        DOUBLE PRECISION,
    intensite_moy_a      DOUBLE PRECISION,
    puissance_max_w      DOUBLE PRECISION,
    nb_mesures           BIGINT,
    nb_anomalies         BIGINT,
    PRIMARY KEY (compteur_id, heure_bucket)
);

-- Hypertable TimescaleDB (partitionnement automatique par temps)
SELECT create_hypertable('conso_horaire', 'heure_bucket', if_not_exists => TRUE);

CREATE INDEX IF NOT EXISTS idx_conso_horaire_compteur
    ON conso_horaire (compteur_id, heure_bucket DESC);

CREATE INDEX IF NOT EXISTS idx_conso_horaire_zone
    ON conso_horaire (zone, heure_bucket DESC);

-- ─────────────────────────────────────────
-- Table : consommation JOURNALIÈRE (Gold)
-- ─────────────────────────────────────────
CREATE TABLE IF NOT EXISTS conso_journaliere (
    compteur_id          TEXT    NOT NULL,
    zone                 TEXT,
    date                 DATE    NOT NULL,
    conso_totale_kwh     DOUBLE PRECISION,
    tension_moy_v        DOUBLE PRECISION,
    puissance_max_w      DOUBLE PRECISION,
    nb_mesures           BIGINT,
    nb_anomalies         BIGINT,
    PRIMARY KEY (compteur_id, date)
);

CREATE INDEX IF NOT EXISTS idx_conso_journaliere_zone
    ON conso_journaliere (zone, date DESC);

-- ─────────────────────────────────────────
-- Table : anomalies détaillées (Gold)
-- ─────────────────────────────────────────
CREATE TABLE IF NOT EXISTS anomalies_detail (
    id                   BIGSERIAL   PRIMARY KEY,
    compteur_id          TEXT        NOT NULL,
    zone                 TEXT,
    event_time           TIMESTAMPTZ NOT NULL,
    consommation_kwh     DOUBLE PRECISION,
    tension_v            DOUBLE PRECISION,
    intensite_a          DOUBLE PRECISION,
    puissance_w          DOUBLE PRECISION,
    puissance_souscrite_kw DOUBLE PRECISION,
    qualite_signal       TEXT
);

SELECT create_hypertable('anomalies_detail', 'event_time', if_not_exists => TRUE);

CREATE INDEX IF NOT EXISTS idx_anomalies_compteur
    ON anomalies_detail (compteur_id, event_time DESC);

-- ─────────────────────────────────────────
-- Vue : tableau de bord Power BI
-- ─────────────────────────────────────────
CREATE OR REPLACE VIEW v_dashboard_quotidien AS
SELECT
    date,
    zone,
    COUNT(DISTINCT compteur_id)   AS nb_compteurs,
    SUM(conso_totale_kwh)         AS conso_totale_kwh,
    AVG(conso_totale_kwh)         AS conso_moy_par_compteur,
    SUM(nb_anomalies)             AS total_anomalies,
    ROUND(
        SUM(nb_anomalies)::NUMERIC /
        NULLIF(SUM(nb_mesures), 0) * 100, 2
    )                             AS taux_anomalies_pct
FROM conso_journaliere
GROUP BY date, zone
ORDER BY date DESC, zone;
