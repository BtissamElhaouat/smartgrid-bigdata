"""Scoring : prévisions à 24 h par poste, au format de la table ml_results (P-02)."""

from __future__ import annotations

from pyspark.ml import PipelineModel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ml.config import ParametresML
from ml.entrainement import COL_PRED
from ml.features import FEATURES, cibles_futures, construire_features

COLONNES_ML_RESULTS = (
    "poste_id",
    "cible_ts",
    "scoring_ts",
    "horizon_h",
    "charge_prevue_kw",
    "taux_charge_prevu_pct",
    "est_surcharge_prevue",
    "seuil_decision_pct",
    "charge_reelle_kw",
    "taux_charge_reel_pct",
    "model_name",
    "model_version",
    "run_id",
)


def instants_scoring(
    spark: SparkSession, backtest_jours: int, scoring_ts: str | None = None
) -> list[str]:
    """Instant(s) de scoring, formatés par Spark (UTC).

    Par défaut, l'heure qui suit la dernière heure observée. Avec `backtest_jours` = N, on
    ajoute les N mêmes instants des jours précédents : leurs 24 h de prévision sont déjà
    observées, ce qui permet la comparaison « prévision contre réel ».
    """
    base = (
        f"TIMESTAMP '{scoring_ts}'"
        if scoring_ts
        else "(SELECT date_trunc('HOUR', max(heure_ts)) + INTERVAL 1 HOUR FROM gold_fact_charge_poste_horaire)"
    )
    expressions = [
        f"CAST({base} - INTERVAL {k} DAYS AS STRING)"
        for k in range(backtest_jours, 0, -1)
    ]
    expressions.append(f"CAST({base} AS STRING)")
    ligne = spark.sql(
        "SELECT " + ", ".join(f"{e} AS t{i}" for i, e in enumerate(expressions))
    ).first()
    return [ligne[i] for i in range(len(expressions))]


def scorer(
    spark: SparkSession,
    modele: PipelineModel,
    seuil_decision_pct: float,
    scoring_ts: str,
    params: ParametresML,
    model_version: str,
    run_id: str | None,
) -> DataFrame:
    """Prévoit les `horizon_h` heures qui suivent `scoring_ts` pour chaque poste.

    Les features n'utilisent que les observations antérieures à `scoring_ts` : un
    backtest à une date passée reproduit exactement ce qu'on aurait prévu ce jour-là.
    """
    cibles = cibles_futures(spark, scoring_ts, params.horizon_h)
    features = construire_features(spark, cibles, params, historique_fin=scoring_ts)
    incomplets = features.filter(" OR ".join(f"{c} IS NULL" for c in FEATURES)).count()
    if incomplets:
        raise ValueError(
            f"{incomplets} ligne(s) sans historique suffisant (8 jours requis) avant {scoring_ts}"
        )
    t0 = F.lit(scoring_ts).cast("timestamp")
    return modele.transform(features).select(
        "poste_id",
        F.col("heure_ts").alias("cible_ts"),
        t0.alias("scoring_ts"),
        ((F.unix_timestamp("heure_ts") - F.unix_timestamp(t0)) / 3600 + 1)
        .cast("int")
        .alias("horizon_h"),
        F.round(F.col(COL_PRED) * F.col("capacite_kw") / 100, 3).alias(
            "charge_prevue_kw"
        ),
        F.round(COL_PRED, 2).alias("taux_charge_prevu_pct"),
        (F.col(COL_PRED) >= seuil_decision_pct).alias("est_surcharge_prevue"),
        F.lit(float(seuil_decision_pct)).alias("seuil_decision_pct"),
        F.col("charge_max_kw").alias("charge_reelle_kw"),
        F.col("taux_charge_max_pct").alias("taux_charge_reel_pct"),
        F.lit(params.nom_modele).alias("model_name"),
        F.lit(model_version).alias("model_version"),
        F.lit(run_id).cast("string").alias("run_id"),
    )
