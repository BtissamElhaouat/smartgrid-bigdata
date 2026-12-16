"""Entraînement : référence naïve contre GBTRegressor (MLlib), découpage temporel, MLflow."""

from __future__ import annotations

import logging
import math
from dataclasses import dataclass, field

import mlflow
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import GBTRegressor
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ml.config import ParametresML
from ml.features import FEATURES, LABEL, cibles_historiques, construire_features
from ml.metriques import choisir_seuil, evaluer
from ml.suivi import journaliser_modele, promouvoir

LOG = logging.getLogger("ml.entrainement")
COL_PRED = "taux_prevu_pct"
COL_NAIF = "naif_pct"  # référence naïve : même heure la veille


def decision_promotion(
    m_test: dict[str, float], m_naif: dict[str, float]
) -> tuple[bool, str]:
    """Le modèle est promu s'il bat la référence naïve sur la MAE **et** s'il ne détecte pas
    moins de surcharges qu'elle (rappel). Le sujet est de détecter les surcharges : une MAE
    meilleure ne suffit pas. Sans surcharge dans le jeu de test, le rappel n'est pas
    calculable et seule la MAE compte.
    """
    if not m_test["mae_kw"] < m_naif["mae_kw"]:
        return False, (
            f"MAE {m_test['mae_kw']:.2f} kW, pas meilleure que la référence naïve "
            f"({m_naif['mae_kw']:.2f})"
        )
    rappel, rappel_naif = m_test["rappel_surcharge"], m_naif["rappel_surcharge"]
    if math.isnan(rappel) or math.isnan(rappel_naif):
        return True, "MAE meilleure ; aucune surcharge en test, rappel non comparé"
    if rappel < rappel_naif:
        return False, (
            f"détecte moins de surcharges que la référence naïve "
            f"(rappel {rappel:.2f} contre {rappel_naif:.2f})"
        )
    return True, (
        f"MAE {m_test['mae_kw']:.2f} kW contre {m_naif['mae_kw']:.2f}, "
        f"rappel {rappel:.2f} contre {rappel_naif:.2f}"
    )


@dataclass
class ResultatEntrainement:
    modele: PipelineModel
    seuil_decision_pct: float
    metriques: dict[str, float]
    bornes: dict[str, str]
    importances: dict[str, float]
    run_id: str | None = None
    version: str | None = None
    meilleur_que_naif: bool = False
    promu: bool = False
    effectifs: dict[str, int] = field(default_factory=dict)


def decouper(
    df: DataFrame, params: ParametresML
) -> tuple[DataFrame, DataFrame, DataFrame, dict[str, str]]:
    """Découpage TEMPOREL : entraînement < validation < test (jours UTC complets, en fin de période).

    Les bornes sont calculées et formatées par Spark (fuseau de session UTC).
    """
    jt, jv = params.jours_test, params.jours_validation
    bornes = df.selectExpr(
        f"CAST(date_trunc('DAY', max(heure_ts)) + INTERVAL 1 DAY - INTERVAL {jt} DAYS AS STRING) AS debut_test",
        f"CAST(date_trunc('DAY', max(heure_ts)) + INTERVAL 1 DAY - INTERVAL {jt + jv} DAYS AS STRING) AS debut_validation",
    ).first()
    debut_val, debut_test = bornes["debut_validation"], bornes["debut_test"]
    train = df.filter(F.col("heure_ts") < F.lit(debut_val).cast("timestamp"))
    val = df.filter(
        (F.col("heure_ts") >= F.lit(debut_val).cast("timestamp"))
        & (F.col("heure_ts") < F.lit(debut_test).cast("timestamp"))
    )
    test = df.filter(F.col("heure_ts") >= F.lit(debut_test).cast("timestamp"))
    return train, val, test, {"debut_validation": debut_val, "debut_test": debut_test}


def construire_pipeline(params: ParametresML) -> Pipeline:
    return Pipeline(
        stages=[
            VectorAssembler(inputCols=list(FEATURES), outputCol="features"),
            GBTRegressor(
                featuresCol="features",
                labelCol=LABEL,
                predictionCol=COL_PRED,
                maxDepth=params.gbt_profondeur,
                maxIter=params.gbt_iterations,
                stepSize=params.gbt_pas,
                seed=params.graine,
            ),
        ]
    )


def _journaliser_metriques(prefixe: str, metriques: dict[str, float]) -> None:
    mlflow.log_metrics(
        {f"{prefixe}{k}": v for k, v in metriques.items() if not math.isnan(v)}
    )


def entrainer(
    spark: SparkSession, params: ParametresML, suivre: bool = True
) -> ResultatEntrainement:
    """Entraîne, évalue (validation puis test) et, si `suivre`, journalise dans MLflow."""
    donnees = (
        construire_features(spark, cibles_historiques(spark), params)
        .dropna(
            subset=[*FEATURES, LABEL]
        )  # les 7 premiers jours n'ont pas tous leurs retards
        .withColumn(COL_NAIF, F.col("retard_24h"))
        .cache()
    )
    train, val, test, bornes = decouper(donnees, params)
    effectifs = {
        "train": train.count(),
        "validation": val.count(),
        "test": test.count(),
    }
    if min(effectifs.values()) == 0:
        raise ValueError(
            f"historique insuffisant pour le découpage {effectifs} : il faut au moins "
            f"7 jours de retards + {params.jours_validation} j de validation + {params.jours_test} j de test"
        )
    LOG.info("découpage temporel %s, bornes %s", effectifs, bornes)

    modele = construire_pipeline(params).fit(train)
    pred_val, pred_test = modele.transform(val).cache(), modele.transform(test).cache()

    seuil, _ = choisir_seuil(
        pred_val,
        COL_PRED,
        params.grille_seuils_pct,
        params.seuil_surcharge_pct,
        params.beta,
    )
    seuil_naif, _ = choisir_seuil(
        pred_val,
        COL_NAIF,
        params.grille_seuils_pct,
        params.seuil_surcharge_pct,
        params.beta,
    )
    m_val = evaluer(pred_val, COL_PRED, seuil, params.seuil_surcharge_pct)
    m_test = evaluer(pred_test, COL_PRED, seuil, params.seuil_surcharge_pct)
    m_naif = evaluer(pred_test, COL_NAIF, seuil_naif, params.seuil_surcharge_pct)
    meilleur, motif = decision_promotion(m_test, m_naif)
    importances = dict(
        sorted(
            zip(
                FEATURES,
                (float(x) for x in modele.stages[-1].featureImportances.toArray()),
            ),
            key=lambda kv: -kv[1],
        )
    )
    resultat = ResultatEntrainement(
        modele=modele,
        seuil_decision_pct=seuil,
        metriques={
            **{f"val_{k}": v for k, v in m_val.items()},
            **{f"test_{k}": v for k, v in m_test.items()},
            **{f"naif_test_{k}": v for k, v in m_naif.items()},
        },
        bornes=bornes,
        importances=importances,
        meilleur_que_naif=meilleur,
        effectifs=effectifs,
    )
    LOG.info(
        "test : MAE %.2f kW (naïf %.2f), RMSE %.2f kW (naïf %.2f), rappel surcharge %.2f, précision %.2f, seuil %.0f %%",
        m_test["mae_kw"],
        m_naif["mae_kw"],
        m_test["rmse_kw"],
        m_naif["rmse_kw"],
        m_test["rappel_surcharge"],
        m_test["precision_surcharge"],
        seuil,
    )
    if not suivre:
        return resultat

    with mlflow.start_run(run_name="gbt_taux_charge_24h") as run:
        mlflow.set_tags(
            {
                "phase": "6",
                "algorithme": "GBTRegressor",
                "decision_promotion": motif,
                **params.etiquettes,
            }
        )
        mlflow.log_params(
            {
                "features": ",".join(FEATURES),
                "label": LABEL,
                "horizon_h": params.horizon_h,
                "gbt_profondeur": params.gbt_profondeur,
                "gbt_iterations": params.gbt_iterations,
                "gbt_pas": params.gbt_pas,
                "graine": params.graine,
                "seuil_surcharge_pct": params.seuil_surcharge_pct,
                "seuil_decision_pct": seuil,
                "seuil_decision_naif_pct": seuil_naif,
                "beta": params.beta,
                **bornes,
                **{f"n_{k}": v for k, v in effectifs.items()},
            }
        )
        _journaliser_metriques("val_", m_val)
        _journaliser_metriques("test_", m_test)
        _journaliser_metriques("naif_test_", m_naif)
        mlflow.log_dict(importances, "importance_features.json")
        resultat.run_id = run.info.run_id
        resultat.version = journaliser_modele(modele, params)
        if resultat.version and meilleur:
            promouvoir(
                params,
                resultat.version,
                {
                    "seuil_decision_pct": str(seuil),
                    "test_mae_kw": f"{m_test['mae_kw']:.3f}",
                },
            )
            resultat.promu = True
        elif not meilleur:
            LOG.warning("modèle non promu : %s", motif)
    return resultat
