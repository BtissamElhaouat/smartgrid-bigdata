"""Cube gold_cube_charge et requêtes types, sur un petit jeu de mocks."""

from __future__ import annotations

import pytest

from analytics.config import ParametresGold
from analytics.cube.requetes import executer_requetes_types
from analytics.gold.controles import controler_cube
from analytics.gold.pipeline import construire_cube, construire_gold
from analytics.mocks.generer import ConfigMock, enregistrer_vues


@pytest.fixture(scope="module")
def cube(spark):
    enregistrer_vues(spark, ConfigMock(jours=3, compteurs_par_poste=4))
    construire_gold(spark, ParametresGold())
    df = construire_cube(spark, ParametresGold()).cache()
    df.createOrReplaceTempView("gold_cube_charge")
    return df


def _scalaire(spark, sql):
    return spark.sql(sql).first()[0]


def test_douze_ensembles_par_jour(spark, cube):
    nb = spark.sql(
        "SELECT date, COUNT(DISTINCT niveau_id) AS n FROM gold_cube_charge GROUP BY date"
    ).collect()
    assert {r.n for r in nb} == {12}


def test_pas_de_poste_sans_son_secteur(spark, cube):
    # ROLLUP(secteur, poste_id) : le niveau « poste détaillé, secteur agrégé » n'existe pas.
    assert (
        _scalaire(
            spark,
            "SELECT COUNT(*) FROM gold_cube_charge WHERE secteur IS NULL AND poste_id IS NOT NULL",
        )
        == 0
    )


def test_total_du_cube_egal_aux_faits(spark, cube):
    assert all(r.ok for r in controler_cube(spark))


def test_mesures_poste_nulles_si_type_client_detaille(spark, cube):
    assert (
        _scalaire(
            spark,
            "SELECT COUNT(*) FROM gold_cube_charge WHERE type_client IS NOT NULL "
            "AND (taux_charge_max_pct IS NOT NULL OR nb_heures_surcharge IS NOT NULL OR nb_surcharges IS NOT NULL)",
        )
        == 0
    )


def test_puissance_max_poste_vient_de_la_charge_synchrone(spark, cube):
    ecarts = spark.sql(
        """
        SELECT c.poste_id, c.date, c.puissance_max_kw, f.charge_max
        FROM gold_cube_charge c
        JOIN (SELECT poste_id, date, ROUND(MAX(charge_max_kw), 3) AS charge_max
              FROM gold_fact_charge_poste_horaire GROUP BY poste_id, date) f
          ON c.poste_id = f.poste_id AND c.date = f.date
        WHERE c.niveau_agregation = 'secteur x poste' AND c.puissance_max_kw <> f.charge_max
        """
    ).collect()
    assert ecarts == []


def test_surcharges_du_cube_egales_aux_faits(spark, cube):
    total = spark.sql(
        "SELECT SUM(nb_heures_surcharge) h, SUM(nb_surcharges) e FROM gold_cube_charge "
        "WHERE niveau_agregation = 'total'"
    ).first()
    heures = _scalaire(
        spark, "SELECT COUNT(*) FROM gold_fact_charge_poste_horaire WHERE est_surcharge"
    )
    episodes = _scalaire(spark, "SELECT COUNT(*) FROM gold_fact_surcharge")
    assert (total.h, total.e) == (heures, episodes)
    assert episodes > 0, (
        "les mocks doivent contenir des surcharges (poste sous-dimensionné)"
    )


def test_requetes_types_s_executent(spark, cube):
    resultats = executer_requetes_types(spark)
    assert set(resultats) == {
        "top10_postes_pointe",
        "energie_secteur_type_client",
        "surcharges_par_tranche",
        "evolution_journaliere",
        "episodes_surcharge",
    }
    for nom, df in resultats.items():
        assert df.count() > 0, nom
