"""Options de la ligne de commande de analytics.build (sans Spark)."""

from analytics.build import TABLES_SILVER, _arguments
from analytics.spark import jars_delta_presents


def test_chemin_silver_lu_dans_l_environnement(monkeypatch):
    monkeypatch.setenv("SMARTGRID_CHEMIN_SILVER", "s3a://lake/silver")
    assert _arguments(["--source", "silver"]).chemin_silver == "s3a://lake/silver"


def test_chemin_silver_absent_par_defaut(monkeypatch):
    monkeypatch.delenv("SMARTGRID_CHEMIN_SILVER", raising=False)
    assert _arguments([]).chemin_silver is None


def test_tables_silver_lues_par_la_gold():
    assert set(TABLES_SILVER) == {
        "silver_releve",
        "silver_compteur",
        "silver_client",
        "silver_poste",
    }


def test_detection_des_jars_delta_renvoie_un_booleen():
    assert isinstance(jars_delta_presents(), bool)
