"""Faits Gold sur un petit jeu construit à la main (valeurs vérifiables de tête).

Poste P1 de 10 kW (facteur de puissance 1). Deux compteurs actifs, A (résidentiel) et
B (commercial), et un compteur C (résidentiel) en service mais muet. Pas de 15 min.

  heure UTC   pas :   :00  :15  :30  :45
  10 h        A        6    1    1    1      poste : 7  7  2  2  -> max 7 (et non 6 + 6 = 12)
              B        1    6    1    1
  11 h        A        6    6    6    1      poste : 11 11 7  2  -> surcharge sur 2 pas
              B        5    5    1    1
  12 h        A        6    1    6    1      poste : 11 2  11 2  -> 2 épisodes séparés
              B        5    1    5    1
"""

from __future__ import annotations

from datetime import date

import pytest

from analytics.config import ParametresGold
from analytics.gold.controles import controler
from analytics.gold.pipeline import DATE_MAX, DATE_MIN, construire_gold
from analytics.tests.conftest import POSTE_10KW, serie, utc

A = [6, 1, 1, 1, 6, 6, 6, 1, 6, 1, 6, 1]
B = [1, 6, 1, 1, 5, 5, 1, 1, 5, 1, 5, 1]
PARAMS = ParametresGold(
    facteur_puissance=1.0, seuil_surcharge_pct=100, seuil_alerte_pct=70
)


def _silver(charger_silver, releves_en_plus=()):
    debut = utc(2026, 11, 23, 10)
    charger_silver(
        serie("A", debut, A) + serie("B", debut, B) + list(releves_en_plus),
        [
            ("A", "P1", "cliA", date(2020, 1, 1), None),
            ("B", "P1", "cliB", date(2020, 1, 1), None),
            ("C", "P1", "cliC", date(2020, 1, 1), None),
        ],
        [("cliA", "residentiel"), ("cliB", "commercial"), ("cliC", "residentiel")],
        [POSTE_10KW],
    )


@pytest.fixture
def gold(spark, charger_silver):
    _silver(charger_silver)
    construire_gold(spark, PARAMS)
    return spark


def _par_heure(spark, table):
    # Heure UTC calculée par Spark : au collect(), PySpark passerait au fuseau de la machine.
    return {
        r.h: r
        for r in spark.sql(f"SELECT hour(heure_ts) AS h, * FROM {table}").collect()
    }


def test_charge_poste_est_la_somme_synchrone(gold):
    h = _par_heure(gold, "gold_fact_charge_poste_horaire")
    assert h[10].charge_max_kw == 7.0
    assert h[10].energie_kwh == pytest.approx((9 + 9) * 0.25)
    assert h[10].charge_moy_kw == pytest.approx(4.5)


def test_taux_de_charge_et_drapeaux(gold):
    h = _par_heure(gold, "gold_fact_charge_poste_horaire")
    assert (h[10].taux_charge_max_pct, h[10].est_surcharge, h[10].est_alerte) == (
        70.0,
        False,
        True,
    )
    assert (h[11].taux_charge_max_pct, h[11].est_surcharge) == (110.0, True)
    assert h[11].duree_surcharge_min == 30
    assert h[12].duree_surcharge_min == 30


def test_episodes_de_surcharge(gold):
    episodes = sorted(
        (r.debut, r.fin, r.duree_min, r.energie_excedentaire_kwh)
        for r in gold.sql(
            "SELECT date_format(debut_ts, 'HH:mm') AS debut, date_format(fin_ts, 'HH:mm') AS fin, * "
            "FROM gold_fact_surcharge"
        ).collect()
    )
    assert episodes == [
        ("11:00", "11:30", 30, pytest.approx(0.5)),  # (11 - 10) kW x 0,25 h x 2 pas
        ("12:00", "12:15", 15, pytest.approx(0.25)),
        ("12:30", "12:45", 15, pytest.approx(0.25)),
    ]


def test_conso_horaire_par_segment_et_completude(gold):
    lignes = {
        (r.type_client, r.h): r
        for r in gold.sql(
            "SELECT hour(heure_ts) AS h, * FROM gold_fact_conso_horaire"
        ).collect()
    }
    res10 = lignes[("residentiel", 10)]
    assert (res10.puissance_max_kw, res10.energie_kwh) == (6.0, pytest.approx(2.25))
    # Le compteur C est attendu mais muet : 4 relevés sur 2 compteurs x 4 pas.
    assert (res10.nb_compteurs_actifs, res10.taux_completude_pct) == (1, 50.0)
    assert lignes[("commercial", 10)].taux_completude_pct == 100.0


def test_profil_client_pseudonymise(gold):
    colonnes = gold.table("gold_profil_conso_client").columns
    assert "client_pseudo_id" in colonnes
    assert not {"nom", "adresse", "telephone", "email", "client_id"} & set(colonnes)


def test_controles_ok(gold):
    assert all(r.ok for r in controler(gold, DATE_MIN, DATE_MAX, 0.25))


def test_controle_detecte_un_releve_orphelin(spark, charger_silver):
    _silver(charger_silver, serie("INCONNU", utc(2026, 11, 23, 10), [3.0]))
    construire_gold(spark, PARAMS)
    resultats = {r.nom: r.ok for r in controler(spark, DATE_MIN, DATE_MAX, 0.25)}
    assert resultats["releves_rattaches"] is False


def test_fenetre_de_calcul(spark, charger_silver):
    _silver(charger_silver)
    construire_gold(spark, PARAMS, "2026-11-23 11:00:00", "2026-11-23 12:00:00")
    heures = {
        r.h
        for r in spark.sql(
            "SELECT hour(heure_ts) AS h FROM gold_fact_charge_poste_horaire"
        ).collect()
    }
    assert heures == {11}
