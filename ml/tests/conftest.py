"""Fixtures de la phase 6 : session Spark partagée et petites Gold construites à la main."""

from __future__ import annotations

import pytest

from analytics.tests.conftest import spark  # noqa: F401 : fixture de session réutilisée

DEBUT = "2026-11-23 00:00:00"  # lundi, UTC


@pytest.fixture
def gold_serie(spark):  # noqa: F811
    """Enregistre une Gold minimale : un poste P1 de 100 kW, taux = numéro de l'heure.

    Avec taux(k) = k, chaque feature a une valeur exacte calculable de tête.
    Paramètre `perturbation` : (à partir de l'heure k, nouvelle valeur) pour tester la fuite.
    """

    def _enregistrer(
        nb_heures: int = 240, perturbation: tuple[int, float] | None = None
    ) -> None:
        apres, valeur = perturbation or (nb_heures + 1, 0.0)
        spark.sql(
            f"""
            SELECT 'P1' AS poste_id,
                   TIMESTAMP '{DEBUT}' + make_interval(0, 0, 0, 0, k, 0, 0) AS heure_ts,
                   CAST(CASE WHEN k >= {apres} THEN {valeur} ELSE k END AS DOUBLE) AS taux_charge_max_pct,
                   CAST(CASE WHEN k >= {apres} THEN {valeur} ELSE k END AS DOUBLE) AS charge_max_kw
            FROM (SELECT explode(sequence(0, {nb_heures - 1})) AS k)
            """
        ).createOrReplaceTempView("gold_fact_charge_poste_horaire")
        spark.sql(
            "SELECT 'P1' AS poste_id, 100.0 AS capacite_kw"
        ).createOrReplaceTempView("gold_dim_poste")
        spark.sql(
            f"""
            SELECT 'P1' AS poste_id, t AS type_client, TIMESTAMP '{DEBUT}' AS heure_ts, e AS energie_kwh
            FROM VALUES ('residentiel', 3.0), ('commercial', 1.0) AS v(t, e)
            """
        ).createOrReplaceTempView("gold_fact_conso_horaire")

    return _enregistrer
