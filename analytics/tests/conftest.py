"""Fixtures communes : une session Spark locale partagée et un chargeur de vues Silver."""

from __future__ import annotations

import shutil
from datetime import UTC, date, datetime, timedelta

import pytest

from analytics.mocks.generer import SCHEMAS


def _java_disponible() -> bool:
    import os

    java_home = os.environ.get("JAVA_HOME")
    return bool(shutil.which("java") or (java_home and os.path.isdir(java_home)))


@pytest.fixture(scope="session")
def spark():
    if not _java_disponible():
        pytest.skip(
            "Java 17 introuvable (JAVA_HOME ou PATH) : Spark ne peut pas démarrer"
        )
    from analytics.spark import obtenir_spark

    session = obtenir_spark("tests-analytics")
    yield session
    session.stop()


def utc(annee: int, mois: int, jour: int, heure: int = 0, minute: int = 0) -> datetime:
    """Horodatage UTC « aware » (un datetime naïf serait lu dans le fuseau de la machine)."""
    return datetime(annee, mois, jour, heure, minute, tzinfo=UTC)


@pytest.fixture
def charger_silver(spark):
    """Enregistre des vues silver_* à partir de lignes Python (schémas des mocks)."""

    def _charger(releves, compteurs, clients, postes) -> None:
        lignes = {
            "silver_releve": releves,
            "silver_compteur": compteurs,
            "silver_client": clients,
            "silver_poste": postes,
        }
        for nom, rows in lignes.items():
            spark.createDataFrame(rows, SCHEMAS[nom]).createOrReplaceTempView(nom)

    return _charger


def serie(
    compteur_id: str, debut: datetime, puissances: list[float], pas_min: int = 15
):
    """Relevés consécutifs d'un compteur à partir de `debut` (index cohérent avec la puissance)."""
    lignes, index = [], 1000.0
    for k, p in enumerate(puissances):
        index += p * pas_min / 60
        lignes.append(
            (
                compteur_id,
                debut + timedelta(minutes=k * pas_min),
                index,
                float(p),
                230.0,
                False,
            )
        )
    return lignes


POSTE_10KW = ("P1", "Poste test", "centre", 10.0, 33.5, -7.6, date(2015, 1, 1))
