"""Vues de publication pour Power BI (sans Spark ni Postgres)."""

import pytest

from analytics.publier import TABLES, TABLES_INTERDITES, vues_publication


def test_aucune_table_au_niveau_client_n_est_exportee():
    assert not TABLES_INTERDITES & set(TABLES)
    for sql in vues_publication(3).values():
        assert "client_pseudo_id" not in sql
        assert "gold_profil_conso_client" not in sql


def test_conso_par_type_de_client_masquee_sous_le_seuil_k():
    sql = vues_publication(3)["conso_type_client"]
    assert "nb_compteurs_actifs >= 3 THEN energie_kwh" in sql
    assert "nb_compteurs_actifs >= 3 THEN puissance_max_kw" in sql
    assert "nb_compteurs_actifs < 3 AS est_masque" in sql


def test_seuil_k_parametrable_et_borne():
    assert "nb_compteurs_actifs >= 5" in vues_publication(5)["conso_type_client"]
    with pytest.raises(ValueError):
        vues_publication(0)


def test_vues_attendues_par_le_rapport():
    assert set(vues_publication(3)) == {
        "dim_poste",
        "dim_temps",
        "charge_poste_horaire",
        "surcharge",
        "conso_type_client",
        "prevision",
    }
