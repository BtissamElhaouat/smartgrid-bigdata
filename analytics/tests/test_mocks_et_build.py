"""Conformité des mocks aux brouillons de contrats, paramètres et point d'entrée."""

from __future__ import annotations

from datetime import timedelta

import pytest

from analytics.build import main
from analytics.config import ParametresGold
from analytics.mocks.generer import ConfigMock, generer_donnees
from analytics.tests.conftest import serie, utc

PETIT = ConfigMock(jours=3, compteurs_par_poste=4)


def test_mocks_cle_unique_et_pas_aligne():
    releves = generer_donnees(PETIT)["silver_releve"]
    cles = {(r[0], r[1]) for r in releves}
    assert len(cles) == len(releves)
    assert all(r[1].minute % 15 == 0 and r[1].second == 0 for r in releves)
    assert all(r[1].utcoffset() == timedelta(0) for r in releves)


def test_mocks_respectent_la_mise_en_service():
    donnees = generer_donnees(PETIT)
    mise_service = {c[0]: c[3] for c in donnees["silver_compteur"]}
    assert all(r[1].date() >= mise_service[r[0]] for r in donnees["silver_releve"])
    assert len(set(mise_service.values())) > 1


def test_mocks_sans_donnees_personnelles():
    donnees = generer_donnees(PETIT)
    assert all(len(c[0]) == 16 for c in donnees["silver_client"])  # pseudo-identifiant
    assert all(len(ligne) == 2 for ligne in donnees["silver_client"])


def test_mocks_deterministes():
    assert (
        generer_donnees(PETIT)["silver_poste"] == generer_donnees(PETIT)["silver_poste"]
    )


@pytest.mark.parametrize(
    "kwargs",
    [
        {"pas_min": 7},
        {"facteur_puissance": 0},
        {"seuil_alerte_pct": 110, "seuil_surcharge_pct": 100},
    ],
)
def test_parametres_invalides(kwargs):
    with pytest.raises(ValueError):
        ParametresGold(**kwargs)


def test_build_sur_mocks_renvoie_0(spark):
    assert (
        main(
            ["--source", "mock", "--mock-jours", "2", "--mock-compteurs-par-poste", "3"]
        )
        == 0
    )


def test_build_renvoie_2_si_controle_en_echec(spark, charger_silver):
    from datetime import date

    from analytics.tests.conftest import POSTE_10KW

    charger_silver(
        serie("C1", utc(2026, 11, 23), [1.0] * 8)
        + serie("ORPHELIN", utc(2026, 11, 23), [2.0]),
        [("C1", "P1", "cli1", date(2020, 1, 1), None)],
        [("cli1", "residentiel")],
        [POSTE_10KW],
    )
    # --source silver lit les vues silver_* déjà enregistrées.
    assert main(["--source", "silver"]) == 2
