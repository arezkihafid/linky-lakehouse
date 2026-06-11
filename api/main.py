"""
FastAPI — Exposition des données Gold (PostgreSQL TimescaleDB)
Endpoints disponibles :
  GET /compteurs                          — liste des compteurs actifs
  GET /consommation/{compteur_id}         — historique horaire d'un compteur
  GET /consommation/{compteur_id}/journalier — historique journalier
  GET /stats/zones                        — agrégation par zone
  GET /anomalies                          — anomalies récentes
  GET /dashboard                          — vue Power BI (daily summary)
"""
import os
from datetime import date, datetime
from typing import Optional

import psycopg2
import psycopg2.extras
from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

app = FastAPI(
    title="Energie API — Compteurs Linky",
    description="API d'accès aux données agrégées des compteurs Linky (Gold Layer)",
    version="1.0.0",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["GET"],
    allow_headers=["*"],
)


def get_conn():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "energie"),
        user=os.getenv("POSTGRES_USER", "energie_user"),
        password=os.getenv("POSTGRES_PASSWORD", "energie_pass"),
        cursor_factory=psycopg2.extras.RealDictCursor,
    )


def query(sql: str, params=None) -> list:
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchall()


# ─── Modèles de réponse ────────────────────────────────────────────────────

class ConsoHoraire(BaseModel):
    compteur_id: str
    heure_bucket: datetime
    tranche_horaire: Optional[str]
    conso_totale_kwh: Optional[float]
    tension_moy_v: Optional[float]
    puissance_max_w: Optional[float]
    nb_mesures: Optional[int]
    nb_anomalies: Optional[int]


class ConsoJournaliere(BaseModel):
    compteur_id: str
    date: date
    conso_totale_kwh: Optional[float]
    nb_anomalies: Optional[int]


class Anomalie(BaseModel):
    compteur_id: str
    zone: Optional[str]
    event_time: datetime
    consommation_kwh: Optional[float]
    tension_v: Optional[float]
    qualite_signal: Optional[str]


# ─── Endpoints ─────────────────────────────────────────────────────────────

@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/compteurs")
def list_compteurs():
    """Retourne la liste des compteurs ayant des données récentes (30 derniers jours)."""
    rows = query("""
        SELECT DISTINCT compteur_id, zone,
               MAX(date) AS derniere_date,
               SUM(conso_totale_kwh) AS conso_30j_kwh
        FROM conso_journaliere
        WHERE date >= CURRENT_DATE - INTERVAL '30 days'
        GROUP BY compteur_id, zone
        ORDER BY compteur_id
    """)
    return {"compteurs": list(rows), "total": len(rows)}


@app.get("/consommation/{compteur_id}")
def get_conso_horaire(
    compteur_id: str,
    date_debut: Optional[date] = Query(None, description="Format YYYY-MM-DD"),
    date_fin:   Optional[date] = Query(None, description="Format YYYY-MM-DD"),
    limit:      int             = Query(168, ge=1, le=8760, description="Max 8760 heures"),
):
    """Consommation horaire d'un compteur (défaut: 7 derniers jours)."""
    if date_debut is None:
        date_debut = "CURRENT_DATE - INTERVAL '7 days'"
        rows = query(
            f"""
            SELECT compteur_id, heure_bucket, tranche_horaire,
                   conso_totale_kwh, tension_moy_v, puissance_max_w,
                   nb_mesures, nb_anomalies
            FROM conso_horaire
            WHERE compteur_id = %s
              AND heure_bucket >= {date_debut}
            ORDER BY heure_bucket DESC
            LIMIT %s
            """,
            (compteur_id, limit),
        )
    else:
        rows = query(
            """
            SELECT compteur_id, heure_bucket, tranche_horaire,
                   conso_totale_kwh, tension_moy_v, puissance_max_w,
                   nb_mesures, nb_anomalies
            FROM conso_horaire
            WHERE compteur_id = %s
              AND heure_bucket::date BETWEEN %s AND %s
            ORDER BY heure_bucket DESC
            LIMIT %s
            """,
            (compteur_id, date_debut, date_fin or date.today(), limit),
        )
    if not rows:
        raise HTTPException(status_code=404, detail=f"Compteur '{compteur_id}' introuvable")
    return {"compteur_id": compteur_id, "mesures": list(rows)}


@app.get("/consommation/{compteur_id}/journalier")
def get_conso_journalier(
    compteur_id: str,
    nb_jours: int = Query(30, ge=1, le=365),
):
    """Consommation journalière d'un compteur."""
    rows = query(
        """
        SELECT compteur_id, date, conso_totale_kwh,
               tension_moy_v, nb_mesures, nb_anomalies
        FROM conso_journaliere
        WHERE compteur_id = %s
          AND date >= CURRENT_DATE - INTERVAL '1 day' * %s
        ORDER BY date DESC
        """,
        (compteur_id, nb_jours),
    )
    return {"compteur_id": compteur_id, "jours": list(rows)}


@app.get("/stats/zones")
def get_stats_zones(nb_jours: int = Query(7, ge=1, le=90)):
    """Consommation agrégée par zone géographique."""
    rows = query(
        """
        SELECT zone,
               COUNT(DISTINCT compteur_id) AS nb_compteurs,
               SUM(conso_totale_kwh) AS conso_totale_kwh,
               AVG(conso_totale_kwh) AS conso_moy_kwh,
               SUM(nb_anomalies) AS total_anomalies
        FROM conso_journaliere
        WHERE date >= CURRENT_DATE - INTERVAL '1 day' * %s
        GROUP BY zone
        ORDER BY conso_totale_kwh DESC
        """,
        (nb_jours,),
    )
    return {"zones": list(rows)}


@app.get("/anomalies")
def get_anomalies(
    limit:      int            = Query(50, ge=1, le=500),
    zone:       Optional[str]  = None,
    compteur_id: Optional[str] = None,
):
    """Anomalies récentes détectées sur les compteurs."""
    filters = []
    params  = []
    if zone:
        filters.append("zone = %s")
        params.append(zone)
    if compteur_id:
        filters.append("compteur_id = %s")
        params.append(compteur_id)

    where = ("WHERE " + " AND ".join(filters)) if filters else ""
    params.append(limit)

    rows = query(
        f"""
        SELECT compteur_id, zone, event_time,
               consommation_kwh, tension_v, qualite_signal
        FROM anomalies_detail
        {where}
        ORDER BY event_time DESC
        LIMIT %s
        """,
        params,
    )
    return {"anomalies": list(rows), "total": len(rows)}


@app.get("/dashboard")
def get_dashboard(nb_jours: int = Query(30, ge=1, le=365)):
    """Vue quotidienne agrégée — utilisée par Power BI."""
    rows = query(
        """
        SELECT *
        FROM v_dashboard_quotidien
        WHERE date >= CURRENT_DATE - INTERVAL '1 day' * %s
        ORDER BY date DESC, zone
        """,
        (nb_jours,),
    )
    return {"dashboard": list(rows)}
