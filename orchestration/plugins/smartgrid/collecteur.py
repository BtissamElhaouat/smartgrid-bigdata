"""Collecte des métriques métier de C-06 (fraîcheur, prévisions, qualité du modèle).

Tourne dans le conteneur Spark (lecture des tables Delta), en dernière tâche du DAG :
    python -m orchestration.plugins.smartgrid.collecteur --chemin-delta /work/data/delta

Codes de retour : 0 succès, 1 erreur technique (y compris Pushgateway configuré mais
injoignable, pour qu'Airflow réessaie), 2 table Gold absente ou vide.
"""

from __future__ import annotations

import argparse
import logging
import math
import os
import sys

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from .metriques import Metrique, pousser

LOG = logging.getLogger("smartgrid.collecteur")
TABLE_GOLD = "gold_fact_charge_poste_horaire"
TABLE_ML = "ml_results"
JOURS_PRODUCTION = 7
SEUIL_SURCHARGE_PCT = 100.0
MODELE = os.environ.get("SMARTGRID_NOM_MODELE", "prevision_charge_poste")


def _epoch(col: str):
    return F.unix_timestamp(F.col(col)).cast("double")


def metriques_table(
    df: DataFrame, couche: str, table: str, col_ts: str
) -> list[Metrique]:
    ligne = df.agg(
        F.count(F.lit(1)).alias("n"), F.max(_epoch(col_ts)).alias("t")
    ).first()
    labels = {"layer": couche, "table": table}
    res = [
        Metrique("smartgrid_table_rows", float(ligne["n"]), labels, "Nombre de lignes")
    ]
    if ligne["t"] is not None:
        res.append(
            Metrique(
                "smartgrid_table_max_event_timestamp_seconds",
                float(ligne["t"]),
                labels,
                "Plus récent horodatage métier de la table (epoch)",
            )
        )
    return res


def metriques_previsions(resultats: DataFrame, nom_modele: str) -> list[Metrique]:
    """Dernier scoring : date, fin d'horizon et nombre de postes prévus en surcharge."""
    dernier = resultats.agg(F.max("scoring_ts").alias("t")).first()["t"]
    if dernier is None:
        return []
    courant = resultats.filter(F.col("scoring_ts") == F.lit(dernier))
    ligne = courant.agg(
        F.max(_epoch("scoring_ts")).alias("scoring"),
        (F.max(_epoch("cible_ts")) + 3600).alias("fin_horizon"),
        F.countDistinct(F.when(F.col("est_surcharge_prevue"), F.col("poste_id"))).alias(
            "postes"
        ),
    ).first()
    labels = {"model_name": nom_modele}
    return [
        Metrique(
            "smartgrid_predictions_last_scoring_timestamp_seconds",
            ligne["scoring"],
            labels,
            "Dernier scoring écrit dans ml_results (epoch)",
        ),
        Metrique(
            "smartgrid_predictions_horizon_end_timestamp_seconds",
            ligne["fin_horizon"],
            labels,
            "Fin de l'horizon couvert par le dernier scoring (epoch)",
        ),
        Metrique(
            "smartgrid_overload_predicted_postes",
            float(ligne["postes"]),
            {"horizon": "24h"},
            "Postes prévus en surcharge dans les 24 h",
        ),
    ]


def _metriques_modele(
    valeurs: dict[str, float], nom_modele: str, version: str, jeu: str
) -> list[Metrique]:
    labels = {"model_name": nom_modele, "model_version": version, "jeu": jeu}
    noms = {
        "mae_kw": ("smartgrid_model_mae_kw", "Erreur absolue moyenne (kW)"),
        "rmse_kw": (
            "smartgrid_model_rmse_kw",
            "Racine de l'erreur quadratique moyenne (kW)",
        ),
        "rappel_surcharge": (
            "smartgrid_model_overload_recall",
            "Rappel sur les heures en surcharge",
        ),
        "precision_surcharge": (
            "smartgrid_model_overload_precision",
            "Précision sur les heures en surcharge",
        ),
    }
    return [
        Metrique(nom, float(valeurs[cle]), labels, aide)
        for cle, (nom, aide) in noms.items()
        if cle in valeurs and valeurs[cle] is not None and not math.isnan(valeurs[cle])
    ]


def metriques_production(
    resultats: DataFrame,
    gold: DataFrame,
    nom_modele: str,
    jours: int = JOURS_PRODUCTION,
) -> list[Metrique]:
    """Qualité réelle des prévisions sur les `jours` derniers jours dont le réel est connu.

    On rejoint ml_results à la Gold (le réel n'est pas mis à jour dans ml_results, P-02).
    Toutes les prévisions comptent, quel que soit leur horizon.
    """
    reel = gold.select(
        "poste_id",
        F.col("heure_ts").alias("cible_ts"),
        F.col("charge_max_kw").alias("reel_kw"),
        F.col("taux_charge_max_pct").alias("reel_pct"),
    )
    joint = resultats.join(reel, ["poste_id", "cible_ts"])
    borne = joint.agg(F.max("cible_ts").alias("t")).first()["t"]
    if borne is None:
        return []
    joint = joint.filter(
        F.col("cible_ts") > F.lit(borne) - F.expr(f"INTERVAL {jours} DAYS")
    )
    reelle = F.col("reel_pct") >= SEUIL_SURCHARGE_PCT
    prevue = F.col("est_surcharge_prevue")
    ligne = joint.agg(
        F.avg(F.abs(F.col("charge_prevue_kw") - F.col("reel_kw"))).alias("mae_kw"),
        F.sqrt(F.avg(F.pow(F.col("charge_prevue_kw") - F.col("reel_kw"), 2))).alias(
            "rmse_kw"
        ),
        F.sum((reelle & prevue).cast("int")).alias("vp"),
        F.sum(reelle.cast("int")).alias("reelles"),
        F.sum(prevue.cast("int")).alias("prevues"),
        F.max_by("model_version", "scoring_ts").alias("version"),
    ).first()
    valeurs = {"mae_kw": ligne["mae_kw"], "rmse_kw": ligne["rmse_kw"]}
    if ligne["reelles"]:
        valeurs["rappel_surcharge"] = ligne["vp"] / ligne["reelles"]
    if ligne["prevues"]:
        valeurs["precision_surcharge"] = ligne["vp"] / ligne["prevues"]
    return _metriques_modele(valeurs, nom_modele, str(ligne["version"]), "production")


def metriques_mlflow(nom_modele: str, alias: str = "champion") -> list[Metrique]:
    """Version en service et métriques de test enregistrées par l'entraînement (phase 6)."""
    try:
        from mlflow import MlflowClient

        client = MlflowClient()
        version = client.get_model_version_by_alias(nom_modele, alias)
        run = client.get_run(version.run_id)
    except Exception as exc:  # noqa: BLE001 - MLflow absent ou pas encore de champion
        LOG.warning("métriques MLflow indisponibles : %s", exc)
        return []
    valeurs = {
        cle.removeprefix("test_"): v
        for cle, v in run.data.metrics.items()
        if cle.startswith("test_")
    }
    info = Metrique(
        "smartgrid_model_info",
        1.0,
        {
            "model_name": nom_modele,
            "model_version": str(version.version),
            "run_id": version.run_id,
        },
        "Version du modèle en service",
    )
    return [info, *_metriques_modele(valeurs, nom_modele, str(version.version), "test")]


def collecter(
    gold: DataFrame, resultats: DataFrame | None, nom_modele: str
) -> list[Metrique]:
    metriques = metriques_table(gold, "gold", TABLE_GOLD, "heure_ts")
    if resultats is not None:
        metriques += metriques_table(resultats, "ml", TABLE_ML, "cible_ts")
        metriques += metriques_previsions(resultats, nom_modele)
        metriques += metriques_production(resultats, gold, nom_modele)
    return metriques


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO, format="%(levelname)s %(name)s : %(message)s"
    )
    p = argparse.ArgumentParser(description="Collecte les métriques métier de C-06.")
    p.add_argument("--chemin-delta", required=True, help="racine des tables Delta")
    p.add_argument("--modele", default=MODELE)
    args = p.parse_args(argv)
    try:
        from delta.tables import DeltaTable

        from analytics.spark import obtenir_spark

        spark = obtenir_spark("collecteur", delta=True)
        chemin_gold = f"{args.chemin_delta}/{TABLE_GOLD}"
        if not DeltaTable.isDeltaTable(spark, chemin_gold):
            LOG.error("table %s absente", chemin_gold)
            return 2
        gold = spark.read.format("delta").load(chemin_gold)
        chemin_ml = f"{args.chemin_delta}/{TABLE_ML}"
        resultats = (
            spark.read.format("delta").load(chemin_ml)
            if DeltaTable.isDeltaTable(spark, chemin_ml)
            else None
        )
        metriques = collecter(gold, resultats, args.modele) + metriques_mlflow(
            args.modele
        )
    except Exception:
        LOG.exception("collecte impossible")
        return 1
    for m in metriques:
        LOG.info("%s %s = %s", m.nom, dict(m.labels), m.valeur)
    configure = bool(
        os.environ.get("SMARTGRID_PUSHGATEWAY_URL") or os.environ.get("PUSHGATEWAY_URL")
    )
    if not pousser(metriques, job="smartgrid_collecteur") and configure:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
