"""Métriques métier calculées par Spark sur de petites tables (pas de Delta : en mémoire)."""

import os
import sys
from datetime import UTC, datetime, timedelta

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession
from smartgrid.collecteur import collecter

T0 = datetime(2026, 12, 10, 0, tzinfo=UTC)


def h(n: int) -> datetime:
    return T0 + timedelta(hours=n)


@pytest.fixture(scope="module")
def spark():
    # Sous Windows, « python » peut désigner le raccourci du Microsoft Store.
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    s = (
        SparkSession.builder.master("local[2]")
        .appName("tests-orchestration")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield s
    s.stop()


@pytest.fixture(scope="module")
def tables(spark):
    gold = spark.createDataFrame(
        [("P1", h(k), 100.0 + k, 50.0 + k) for k in range(3)]
        + [("P2", h(k), 200.0, 105.0 if k == 1 else 80.0) for k in range(3)],
        "poste_id string, heure_ts timestamp, charge_max_kw double, taux_charge_max_pct double",
    )
    # Scoring à h(0) (réel connu) puis scoring à h(3) (futur, 2 heures prévues).
    ml = spark.createDataFrame(
        [("P1", h(k), h(0), 110.0 + k, False, "1") for k in range(3)]
        + [("P2", h(k), h(0), 200.0, k >= 1, "1") for k in range(3)]
        + [("P1", h(3 + k), h(3), 100.0, False, "2") for k in range(2)]
        + [("P2", h(3 + k), h(3), 210.0, True, "2") for k in range(2)],
        "poste_id string, cible_ts timestamp, scoring_ts timestamp, charge_prevue_kw double, "
        "est_surcharge_prevue boolean, model_version string",
    )
    return gold, ml


@pytest.fixture(scope="module")
def metriques(tables):
    gold, ml = tables
    return {
        (m.nom, tuple(sorted(m.labels.items()))): m.valeur
        for m in collecter(gold, ml, "mdl")
    }


def _valeur(metriques, nom, **labels):
    return metriques[(nom, tuple(sorted(labels.items())))]


def test_fraicheur_et_volume(metriques):
    assert (
        _valeur(
            metriques,
            "smartgrid_table_rows",
            layer="gold",
            table="gold_fact_charge_poste_horaire",
        )
        == 6
    )
    assert (
        _valeur(
            metriques,
            "smartgrid_table_max_event_timestamp_seconds",
            layer="gold",
            table="gold_fact_charge_poste_horaire",
        )
        == h(2).timestamp()
    )
    assert (
        _valeur(metriques, "smartgrid_table_rows", layer="ml", table="ml_results") == 10
    )


def test_dernier_scoring_et_horizon(metriques):
    assert (
        _valeur(
            metriques,
            "smartgrid_predictions_last_scoring_timestamp_seconds",
            model_name="mdl",
        )
        == h(3).timestamp()
    )
    # Dernière heure prévue h(4) : l'horizon couvre jusqu'à h(5).
    assert (
        _valeur(
            metriques,
            "smartgrid_predictions_horizon_end_timestamp_seconds",
            model_name="mdl",
        )
        == h(5).timestamp()
    )
    assert _valeur(metriques, "smartgrid_overload_predicted_postes", horizon="24h") == 1


def test_qualite_en_production(metriques):
    labels = {"model_name": "mdl", "model_version": "1", "jeu": "production"}
    # Écarts P1 : 10, 10, 10 ; P2 : 0, 0, 0 (seul le scoring h(0) a un réel connu).
    assert _valeur(metriques, "smartgrid_model_mae_kw", **labels) == pytest.approx(5.0)
    assert _valeur(metriques, "smartgrid_model_rmse_kw", **labels) == pytest.approx(
        50**0.5
    )
    # Une seule surcharge réelle (P2, h(1)), vue ; deux alertes (P2 h(1), h(2)).
    assert _valeur(metriques, "smartgrid_model_overload_recall", **labels) == 1.0
    assert _valeur(metriques, "smartgrid_model_overload_precision", **labels) == 0.5


def test_sans_ml_results_seule_la_gold_est_mesuree(tables):
    gold, _ = tables
    noms = {m.nom for m in collecter(gold, None, "mdl")}
    assert noms == {
        "smartgrid_table_rows",
        "smartgrid_table_max_event_timestamp_seconds",
    }
