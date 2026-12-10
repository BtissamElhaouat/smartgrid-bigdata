"""Features : valeurs exactes, absence de fuite temporelle, calendrier, cibles futures."""

from __future__ import annotations

import pytest

from ml.config import ParametresML
from ml.features import (
    FEATURES,
    cibles_futures,
    cibles_historiques,
    construire_features,
)
from ml.tests.conftest import DEBUT


def _par_heure(spark, df):
    """Indexe les lignes par numéro d'heure depuis DEBUT (calculé par Spark, en UTC)."""
    df.createOrReplaceTempView("ml_tmp_test")
    lignes = spark.sql(
        f"SELECT CAST((unix_timestamp(heure_ts) - unix_timestamp(TIMESTAMP '{DEBUT}')) / 3600 AS INT) AS k, * "
        "FROM ml_tmp_test"
    ).collect()
    return {r.k: r for r in lignes}


def test_valeurs_exactes_des_retards_et_fenetres(spark, gold_serie):
    gold_serie()
    f = _par_heure(spark, construire_features(spark, cibles_historiques(spark)))
    k = 200
    assert f[k].retard_24h == k - 24
    assert f[k].retard_168h == k - 168
    assert f[k].moy_24h == pytest.approx(k - 35.5)  # moyenne de k-47 … k-24
    assert f[k].max_24h == k - 24
    assert f[k].moy_7j == pytest.approx(k - 107.5)  # moyenne de k-191 … k-24
    assert f[k].meme_heure_moy_7j == pytest.approx(k - 96)  # moyenne de k-24j, j = 1…7
    assert f[k].taux_charge_max_pct == k  # le label, lui, est la valeur à l'heure k
    assert (f[k].part_residentiel, f[k].part_commercial, f[k].part_industriel) == (
        0.75,
        0.25,
        0.0,
    )


def test_retards_absents_en_debut_d_historique(spark, gold_serie):
    gold_serie()
    f = _par_heure(spark, construire_features(spark, cibles_historiques(spark)))
    assert f[30].retard_24h == 6
    assert f[30].retard_168h is None  # pas encore 7 jours d'historique


def test_aucune_fuite_temporelle(spark, gold_serie):
    """Changer les données dans les 23 h qui précèdent l'heure k ne change aucune feature de k."""
    k = 200
    gold_serie()
    reference = _par_heure(
        spark, construire_features(spark, cibles_historiques(spark))
    )[k]
    gold_serie(perturbation=(k - 23, 9999.0))  # toutes les heures ≥ k-23 sont faussées
    perturbe = _par_heure(spark, construire_features(spark, cibles_historiques(spark)))[
        k
    ]
    for nom in FEATURES:
        assert getattr(perturbe, nom) == getattr(reference, nom), nom
    assert perturbe.taux_charge_max_pct == 9999.0  # seul le label a changé


def test_historique_fin_borne_les_donnees(spark, gold_serie):
    """En scoring, seules les observations antérieures à historique_fin sont utilisées."""
    gold_serie()
    fin = "2026-12-01 08:00:00"  # heure 200
    cibles = cibles_futures(spark, fin, 24)
    complet = _par_heure(spark, construire_features(spark, cibles, historique_fin=fin))
    gold_serie(perturbation=(200, 9999.0))  # on fausse tout ce qui suit le scoring
    tronque = _par_heure(
        spark,
        construire_features(spark, cibles_futures(spark, fin, 24), historique_fin=fin),
    )
    assert set(complet) == set(range(200, 224))
    for k in complet:
        for nom in FEATURES:
            assert getattr(tronque[k], nom) == getattr(complet[k], nom), (k, nom)


def test_calendrier_en_heure_locale(spark, gold_serie):
    gold_serie()
    params = ParametresML(fuseau="+01:00")
    f = _par_heure(spark, construire_features(spark, cibles_historiques(spark), params))
    assert (f[0].heure, f[0].jour_semaine, f[0].est_weekend, f[0].mois) == (1, 1, 0, 11)
    assert (f[5 * 24].jour_semaine, f[5 * 24].est_weekend) == (6, 1)  # samedi 28/11


def test_cibles_futures(spark, gold_serie):
    gold_serie()
    heures = _par_heure(spark, cibles_futures(spark, "2026-12-01 08:00:00", 24))
    assert sorted(heures) == list(range(200, 224))
