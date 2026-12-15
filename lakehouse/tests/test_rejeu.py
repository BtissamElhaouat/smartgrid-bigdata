import json
from datetime import UTC, datetime, timedelta

import pytest

from lakehouse.bronze import ingerer
from lakehouse.silver import releves
from scripts import kappa_replay

pytest.importorskip("pyspark")

DEBUT = datetime(2026, 12, 1, tzinfo=UTC)


def test_lire_regles():
    assert kappa_replay.lire_regles(
        ["PAS_IMPUTABLES_MAX=8", "TOLERANCE_RELATIVE=0.7"]
    ) == {
        "PAS_IMPUTABLES_MAX": 8.0,
        "TOLERANCE_RELATIVE": 0.7,
    }
    with pytest.raises(ValueError, match="NOM=VALEUR"):
        kappa_replay.lire_regles(["PAS_IMPUTABLES_MAX"])


def test_appliquer_regles_change_la_regle_de_silver(monkeypatch):
    monkeypatch.setattr(releves, "PAS_IMPUTABLES_MAX", 4)
    kappa_replay.appliquer_regles({"PAS_IMPUTABLES_MAX": 8.0})
    assert releves.PAS_IMPUTABLES_MAX == 8 and isinstance(
        releves.PAS_IMPUTABLES_MAX, int
    )
    with pytest.raises(ValueError, match="inconnue"):
        kappa_replay.appliquer_regles({"SEL": 1})


def test_comparaison_signale_les_ecarts():
    c = kappa_replay.comparer({"a": 1, "b": 2}, {"a": 1, "b": 3, "c": 4})
    assert {x["indicateur"]: x["identique"] for x in c} == {
        "a": True,
        "b": False,
        "c": False,
    }


def test_somme_de_controle_ne_depend_pas_de_l_ordre(spark):
    a = spark.createDataFrame([("x", 1), ("y", 2)], "k string, v int")
    b = spark.createDataFrame([("y", 2), ("x", 1)], "k string, v int")
    c = spark.createDataFrame([("x", 1), ("y", 3)], "k string, v int")
    assert kappa_replay.somme_de_controle(
        a, ["k", "v"]
    ) == kappa_replay.somme_de_controle(b, ["k", "v"])
    assert kappa_replay.somme_de_controle(
        a, ["k", "v"]
    ) != kappa_replay.somme_de_controle(c, ["k", "v"])


def message(n, offset):
    mesure = DEBUT + timedelta(minutes=15 * n)
    valeur = {
        "compteur_id": "CPT-000001",
        "mesure_ts": mesure.strftime("%Y-%m-%dT%H:%M:%S.000Z"),
        "emission_ts": (mesure + timedelta(minutes=15, seconds=2)).strftime(
            "%Y-%m-%dT%H:%M:%S.000Z"
        ),
        "index_kwh": 1000.0 + n,
        "puissance_kw": 4.0,
        "tension_v": 230.0,
    }
    return (b"CPT-000001", json.dumps(valeur).encode(), "releve", 0, offset, DEBUT)


def test_indicateurs_de_bronze_identiques_apres_reecriture(spark, tmp_path):
    """Réécrire les mêmes messages dans une autre racine donne les mêmes indicateurs (idempotence)."""
    lot = spark.createDataFrame(
        [message(i, i) for i in range(5)],
        "key binary, value binary, topic string, partition int, offset long, timestamp timestamp",
    )
    a, b = (tmp_path / "a").as_posix(), (tmp_path / "b").as_posix()
    ingerer.ecrire_lot(spark, lot, a)
    ingerer.ecrire_lot(spark, lot, b)
    ingerer.ecrire_lot(spark, lot, b)  # un rejeu de plus ne change rien
    ia = kappa_replay.indicateurs(spark, a, (tmp_path / "s1").as_posix(), None, None)
    ib = kappa_replay.indicateurs(spark, b, (tmp_path / "s2").as_posix(), None, None)
    assert ia["bronze_kafka_releve.lignes"] == 5
    assert ia == ib
