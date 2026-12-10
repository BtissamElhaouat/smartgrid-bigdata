"""Variables explicatives (features) de la prévision de charge, à partir de la Gold.

Principe anti-fuite : pour prévoir l'heure t, on n'utilise que des taux de charge
observés au plus tard à t - 24 h. Un seul modèle couvre donc tout l'horizon de 24 h :
au moment du scoring T, toutes les heures cibles t de [T, T + 23 h] ont leurs variables
calculables à partir des données antérieures à T.

Entrées : vues ou tables gold_fact_charge_poste_horaire, gold_fact_conso_horaire,
gold_dim_poste, plus une vue `ml_tmp_cibles(poste_id, heure_ts)` qui liste les lignes à
décrire (historique pour l'entraînement, heures futures pour le scoring).
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession

from analytics.config import FERIES_FIXES
from ml.config import ParametresML

# Retards (en heures) du taux de charge : même heure il y a 1, 2, 3 et 7 jours.
RETARDS_H = (24, 48, 72, 168)
# Fenêtres glissantes terminées à t - 24 h : (début, fin) en heures avant t, agrégat.
FENETRES = {
    "moy_24h": (47, 24, "AVG"),
    "max_24h": (47, 24, "MAX"),
    "moy_7j": (191, 24, "AVG"),
    "max_7j": (191, 24, "MAX"),
}
MEME_HEURE_JOURS = range(1, 8)  # même heure, de J-1 à J-7

FEATURES = (
    *(f"retard_{r}h" for r in RETARDS_H),
    *FENETRES,
    "meme_heure_moy_7j",
    "heure",
    "jour_semaine",
    "est_weekend",
    "est_ferie",
    "mois",
    "capacite_kw",
    "part_residentiel",
    "part_commercial",
    "part_industriel",
)
LABEL = "taux_charge_max_pct"
H_EPOCH = "CAST(unix_timestamp({col}) / 3600 AS BIGINT)"  # numéro d'heure depuis 1970


def _fenetre(debut: int, fin: int) -> str:
    return f"OVER (PARTITION BY poste_id ORDER BY h RANGE BETWEEN {debut} PRECEDING AND {fin} PRECEDING)"


def sql_features(params: ParametresML, historique_fin: str | None) -> str:
    """Construit la requête Spark SQL des features (générée pour rester lisible)."""
    filtre = (
        f"WHERE f.heure_ts < TIMESTAMP '{historique_fin}'" if historique_fin else ""
    )
    filtre_conso = (
        f"WHERE heure_ts < TIMESTAMP '{historique_fin}'" if historique_fin else ""
    )
    retards = ",\n        ".join(
        f"MAX(taux) {_fenetre(r, r)} AS retard_{r}h" for r in RETARDS_H
    )
    fenetres = ",\n        ".join(
        f"{agg}(taux) {_fenetre(d, f)} AS {nom}"
        for nom, (d, f, agg) in FENETRES.items()
    )
    meme_heure = ",\n        ".join(
        f"MAX(taux) {_fenetre(24 * j, 24 * j)} AS mh_{j}" for j in MEME_HEURE_JOURS
    )
    somme_mh = " + ".join(f"coalesce(mh_{j}, 0)" for j in MEME_HEURE_JOURS)
    nb_mh = " + ".join(
        f"CASE WHEN mh_{j} IS NULL THEN 0 ELSE 1 END" for j in MEME_HEURE_JOURS
    )
    feries = ", ".join(f"'{j}'" for j in FERIES_FIXES)
    return f"""
WITH serie AS (
    SELECT f.poste_id, {H_EPOCH.format(col="f.heure_ts")} AS h, f.taux_charge_max_pct AS taux
    FROM gold_fact_charge_poste_horaire f
    {filtre}
),
cibles AS (
    SELECT poste_id, heure_ts, {H_EPOCH.format(col="heure_ts")} AS h FROM ml_tmp_cibles
),
tout AS (
    SELECT poste_id, h, taux, false AS est_cible FROM serie
    UNION ALL
    SELECT poste_id, h, CAST(NULL AS DOUBLE) AS taux, true AS est_cible FROM cibles
),
fenetres AS (
    SELECT poste_id, h, est_cible,
        {retards},
        {fenetres},
        {meme_heure}
    FROM tout
),
parts AS (
    -- Mix de clientèle du poste (attribut structurel), calculé sur l'historique disponible.
    SELECT poste_id,
           SUM(CASE WHEN type_client = 'residentiel' THEN energie_kwh ELSE 0 END) / SUM(energie_kwh) AS part_residentiel,
           SUM(CASE WHEN type_client = 'commercial'  THEN energie_kwh ELSE 0 END) / SUM(energie_kwh) AS part_commercial,
           SUM(CASE WHEN type_client = 'industriel'  THEN energie_kwh ELSE 0 END) / SUM(energie_kwh) AS part_industriel
    FROM gold_fact_conso_horaire
    {filtre_conso}
    GROUP BY poste_id
),
calendrier AS (
    SELECT poste_id, heure_ts, h, from_utc_timestamp(heure_ts, '{params.fuseau}') AS locale FROM cibles
)
SELECT
    c.poste_id,
    c.heure_ts,
    {", ".join(f"w.retard_{r}h" for r in RETARDS_H)},
    {", ".join(f"w.{nom}" for nom in FENETRES)},
    ({somme_mh}) / nullif({nb_mh}, 0)                       AS meme_heure_moy_7j,
    hour(c.locale)                                          AS heure,
    weekday(c.locale) + 1                                   AS jour_semaine,
    CAST(weekday(c.locale) >= 5 AS INT)                     AS est_weekend,
    CAST(date_format(c.locale, 'MM-dd') IN ({feries}) AS INT) AS est_ferie,
    month(c.locale)                                         AS mois,
    p.capacite_kw,
    coalesce(m.part_residentiel, 0) AS part_residentiel,
    coalesce(m.part_commercial, 0)  AS part_commercial,
    coalesce(m.part_industriel, 0)  AS part_industriel,
    s.taux_charge_max_pct,
    s.charge_max_kw
FROM calendrier c
JOIN fenetres w ON c.poste_id = w.poste_id AND c.h = w.h AND w.est_cible
JOIN gold_dim_poste p ON c.poste_id = p.poste_id
LEFT JOIN parts m ON c.poste_id = m.poste_id
LEFT JOIN gold_fact_charge_poste_horaire s ON c.poste_id = s.poste_id AND c.heure_ts = s.heure_ts
"""


def construire_features(
    spark: SparkSession,
    cibles: DataFrame,
    params: ParametresML | None = None,
    historique_fin: str | None = None,
) -> DataFrame:
    """Décrit chaque (poste_id, heure_ts) de `cibles` par ses features et son label.

    Args:
        historique_fin: n'utiliser que les observations strictement antérieures à cet
            instant UTC (« AAAA-MM-JJ hh:mm:ss »). Indispensable pour un backtest.
    """
    cibles.select("poste_id", "heure_ts").createOrReplaceTempView("ml_tmp_cibles")
    return spark.sql(sql_features(params or ParametresML(), historique_fin))


def cibles_historiques(spark: SparkSession) -> DataFrame:
    """Toutes les heures observées : base d'entraînement."""
    return spark.sql("SELECT poste_id, heure_ts FROM gold_fact_charge_poste_horaire")


def cibles_futures(spark: SparkSession, scoring_ts: str, horizon_h: int) -> DataFrame:
    """Les heures [scoring_ts, scoring_ts + horizon_h[ pour chaque poste."""
    return spark.sql(
        f"""
        SELECT poste_id, explode(sequence(
                   TIMESTAMP '{scoring_ts}',
                   TIMESTAMP '{scoring_ts}' + INTERVAL {horizon_h - 1} HOURS,
                   INTERVAL 1 HOUR)) AS heure_ts
        FROM gold_dim_poste
        """
    )
