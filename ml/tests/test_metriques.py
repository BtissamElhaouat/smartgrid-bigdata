"""Mesures de qualité et choix du seuil de décision, sur des valeurs calculables de tête."""

from __future__ import annotations

import math

import pytest

from ml.metriques import choisir_seuil, evaluer, f_beta

# (taux réel, taux prévu) ; capacité 200 kW : 1 point de taux = 2 kW.
LIGNES = [
    (120.0, 110.0),  # surcharge réelle, prévue au-dessus de 95 et de 100 : vrai positif
    (105.0, 96.0),  # surcharge réelle, prévue seulement si le seuil ≤ 96
    (80.0, 98.0),  # pas de surcharge, mais fausse alerte si le seuil ≤ 98
    (50.0, 50.0),  # rien
]


@pytest.fixture
def predictions(spark):
    return spark.createDataFrame(
        [(r, p, 200.0) for r, p in LIGNES],
        "taux_charge_max_pct double, pred double, capacite_kw double",
    )


def test_erreurs_en_kw(predictions):
    m = evaluer(predictions, "pred", 100, 100)
    erreurs_kw = [abs(p - r) * 2 for r, p in LIGNES]  # 20, 18, 36, 0
    assert m["mae_kw"] == pytest.approx(sum(erreurs_kw) / 4)
    assert m["rmse_kw"] == pytest.approx(math.sqrt(sum(e * e for e in erreurs_kw) / 4))
    assert m["mae_pct"] == pytest.approx(sum(erreurs_kw) / 4 / 2)


@pytest.mark.parametrize(
    ("seuil", "rappel", "precision"),
    [(100, 0.5, 1.0), (97, 0.5, 0.5), (95, 1.0, 2 / 3)],
)
def test_rappel_precision_selon_le_seuil(predictions, seuil, rappel, precision):
    m = evaluer(predictions, "pred", seuil, 100)
    assert (m["surcharges_reelles"], m["rappel_surcharge"]) == (2, rappel)
    assert m["precision_surcharge"] == pytest.approx(precision)


def test_f_beta():
    assert f_beta(1.0, 1.0, 2) == pytest.approx(1.0)
    assert f_beta(1.0, 0.5, 2) > f_beta(0.5, 1.0, 2)  # bêta = 2 favorise le rappel
    assert f_beta(math.nan, 0.5, 2) == 0.0


def test_choix_du_seuil_favorise_le_rappel(predictions):
    seuil, score = choisir_seuil(predictions, "pred", (90.0, 95.0, 100.0), 100, beta=2)
    # 90 et 95 donnent rappel 1 et précision 2/3 ; à égalité on garde le plus haut.
    assert seuil == 95.0
    assert score == pytest.approx(f_beta(1.0, 2 / 3, 2))


def test_sans_surcharge_reelle_on_garde_le_seuil_metier(spark):
    df = spark.createDataFrame(
        [(50.0, 60.0, 100.0)],
        "taux_charge_max_pct double, pred double, capacite_kw double",
    )
    seuil, score = choisir_seuil(df, "pred", (80.0, 90.0), 100, beta=2)
    assert seuil == 100 and math.isnan(score)
