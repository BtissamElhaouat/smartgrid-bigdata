"""Dimension temps : heure locale, tranches horaires, calendrier.

Les tests de tranches utilisent un décalage fixe (+01:00) pour ne pas dépendre de la
version de tzdata de la JVM. Un test à part vérifie que la JVM connaît le passage du
Maroc à UTC+0 (20/09/2026).
"""

from __future__ import annotations

from datetime import date

import pytest

from analytics.config import ParametresGold
from analytics.gold.pipeline import construire_gold
from analytics.tests.conftest import POSTE_10KW, serie, utc


@pytest.fixture
def dim_temps(spark, charger_silver):
    # Une mesure par heure du mercredi 18/11 (férié) au mardi 24/11 2026, en UTC.
    releves = serie("C1", utc(2026, 11, 18), [1.0] * (7 * 24), pas_min=60)
    charger_silver(
        releves,
        [("C1", "P1", "cli1", date(2020, 1, 1), None)],
        [("cli1", "residentiel")],
        [POSTE_10KW],
    )
    construire_gold(
        spark, ParametresGold(pas_min=60, facteur_puissance=1.0, fuseau="+01:00")
    )
    # La clé est formatée par Spark (fuseau de session UTC) : au collect(), PySpark convertirait
    # les timestamps dans le fuseau de la machine.
    lignes = spark.sql(
        "SELECT date_format(heure_ts, 'yyyy-MM-dd HH') AS cle, * FROM gold_dim_temps"
    )
    return {r.cle: r for r in lignes.collect()}


def test_une_ligne_par_heure_sans_trou(dim_temps):
    assert len(dim_temps) == 7 * 24


@pytest.mark.parametrize(
    ("heure_utc", "heure_locale", "tranche"),
    [
        (5, 6, "creuse"),
        (6, 7, "pleine"),
        (16, 17, "pleine"),
        (17, 18, "pointe"),
        (20, 21, "pointe"),
        (21, 22, "creuse"),
    ],
)
def test_tranche_calculee_en_heure_locale(dim_temps, heure_utc, heure_locale, tranche):
    ligne = dim_temps[f"2026-11-23 {heure_utc:02d}"]
    assert ligne.heure == heure_locale  # fuseau de test : UTC+1
    assert ligne.tranche_horaire == tranche


def test_calendrier(dim_temps):
    lundi = dim_temps["2026-11-23 10"]
    assert (lundi.jour_semaine, lundi.est_weekend, lundi.mois, lundi.saison) == (
        1,
        False,
        11,
        "automne",
    )
    samedi = dim_temps["2026-11-21 10"]
    assert (samedi.jour_semaine, samedi.est_weekend) == (6, True)
    assert dim_temps["2026-11-18 10"].est_ferie  # fête de l'indépendance
    assert not dim_temps["2026-11-19 10"].est_ferie


def test_date_locale_differente_de_la_date_utc(dim_temps):
    # 23 h UTC le 22/11 = minuit local le 23/11
    assert dim_temps["2026-11-22 23"].date == date(2026, 11, 23)


def test_jvm_connait_le_maroc_en_utc0(spark):
    """tzdata >= 2026c : Africa/Casablanca = UTC+0 depuis le 20/09/2026, UTC+1 avant."""
    avant, apres = spark.sql(
        "SELECT hour(from_utc_timestamp(TIMESTAMP '2026-07-01 12:00:00', 'Africa/Casablanca')), "
        "hour(from_utc_timestamp(TIMESTAMP '2026-11-23 12:00:00', 'Africa/Casablanca'))"
    ).first()
    assert (avant, apres) == (13, 12), (
        "tzdata de la JVM trop ancienne : mettre à jour Java"
    )
