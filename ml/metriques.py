"""Mesures de qualité : erreur de prévision (kW) et détection des surcharges."""

from __future__ import annotations

import math

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from ml.features import LABEL


def evaluer(
    df: DataFrame, col_pred: str, seuil_decision_pct: float, seuil_surcharge_pct: float
) -> dict[str, float]:
    """MAE et RMSE en kW, rappel, précision et F1 sur les heures en surcharge.

    Une heure est réellement en surcharge si taux réel ≥ seuil_surcharge_pct ; elle est
    prévue en surcharge si taux prévu ≥ seuil_decision_pct. Les mesures non définies
    (aucune surcharge réelle ou prévue) valent NaN.
    """
    erreur_kw = (F.col(col_pred) - F.col(LABEL)) * F.col("capacite_kw") / 100
    reel = F.col(LABEL) >= seuil_surcharge_pct
    prevu = F.col(col_pred) >= seuil_decision_pct
    ligne = df.agg(
        F.count("*").alias("n"),
        F.avg(F.abs(erreur_kw)).alias("mae_kw"),
        F.sqrt(F.avg(erreur_kw * erreur_kw)).alias("rmse_kw"),
        F.avg(F.abs(F.col(col_pred) - F.col(LABEL))).alias("mae_pct"),
        F.sum((reel & prevu).cast("int")).alias("vp"),
        F.sum((~reel & prevu).cast("int")).alias("fp"),
        F.sum((reel & ~prevu).cast("int")).alias("fn"),
    ).first()
    vp, fp, fn = (ligne[k] or 0 for k in ("vp", "fp", "fn"))
    rappel = vp / (vp + fn) if vp + fn else math.nan
    precision = vp / (vp + fp) if vp + fp else math.nan
    f1 = (
        2 * rappel * precision / (rappel + precision)
        if not math.isnan(rappel) and not math.isnan(precision) and rappel + precision
        else math.nan
    )
    return {
        "n": float(ligne["n"]),
        "mae_kw": float(ligne["mae_kw"] if ligne["mae_kw"] is not None else math.nan),
        "rmse_kw": float(
            ligne["rmse_kw"] if ligne["rmse_kw"] is not None else math.nan
        ),
        "mae_pct": float(
            ligne["mae_pct"] if ligne["mae_pct"] is not None else math.nan
        ),
        "surcharges_reelles": float(vp + fn),
        "surcharges_prevues": float(vp + fp),
        "rappel_surcharge": rappel,
        "precision_surcharge": precision,
        "f1_surcharge": f1,
    }


def f_beta(rappel: float, precision: float, beta: float) -> float:
    if math.isnan(rappel) or math.isnan(precision) or rappel + precision == 0:
        return 0.0
    b2 = beta * beta
    return (1 + b2) * precision * rappel / (b2 * precision + rappel)


def choisir_seuil(
    df: DataFrame,
    col_pred: str,
    grille: tuple[float, ...],
    seuil_surcharge_pct: float,
    beta: float,
) -> tuple[float, float]:
    """Seuil de décision qui maximise le F-bêta (à égalité : le plus haut, moins d'alertes).

    Renvoie (seuil, f_beta). S'il n'y a aucune surcharge réelle, garde le seuil métier.
    """
    meilleur, score_max = seuil_surcharge_pct, -1.0
    for seuil in sorted(grille):
        m = evaluer(df, col_pred, seuil, seuil_surcharge_pct)
        if m["surcharges_reelles"] == 0:
            return seuil_surcharge_pct, math.nan
        score = f_beta(m["rappel_surcharge"], m["precision_surcharge"], beta)
        if score >= score_max:
            meilleur, score_max = seuil, score
    return meilleur, score_max
