"""Indicateurs de contrôle de la Gold avant et après rejeu (phase 10)."""

from __future__ import annotations

from analytics.indicateurs import comparer, indicateurs_table


def test_somme_independante_de_l_ordre(spark):
    a = spark.createDataFrame(
        [(1, "P1", 2.5), (2, "P2", None)], "id int, poste_id string, energie_kwh double"
    )
    b = spark.createDataFrame(
        [(2, "P2", None), (1, "P1", 2.5)], "id int, poste_id string, energie_kwh double"
    )
    ia, ib = indicateurs_table(a.repartition(2)), indicateurs_table(b.coalesce(1))
    assert ia == ib
    assert ia["lignes"] == 2
    assert ia["energie_kwh"] == 2.5


def test_une_valeur_changee_change_la_somme(spark):
    a = spark.createDataFrame([(1, "P1")], "id int, poste_id string")
    b = spark.createDataFrame([(1, "P9")], "id int, poste_id string")
    assert (
        indicateurs_table(a)["somme_controle"] != indicateurs_table(b)["somme_controle"]
    )


def test_nul_et_texte_vide_distincts(spark):
    a = spark.createDataFrame([(1, None)], "id int, poste_id string")
    b = spark.createDataFrame([(1, "")], "id int, poste_id string")
    assert (
        indicateurs_table(a)["somme_controle"] != indicateurs_table(b)["somme_controle"]
    )


def test_comparer():
    avant = {"t1": {"lignes": 1}, "t2": {"lignes": 2}}
    assert comparer(avant, dict(avant)) == []
    ecarts = comparer(
        avant, {"t1": {"lignes": 1}, "t2": {"lignes": 3}, "t3": {"lignes": 0}}
    )
    assert [e["table"] for e in ecarts] == ["t2", "t3"]


def test_bruit_d_arrondi_ignore(spark):
    """Une somme en double recalculée dans un autre ordre ne change que les derniers chiffres."""
    a = spark.createDataFrame([(1, 0.1 + 0.2)], "id int, energie_kwh double")
    b = spark.createDataFrame([(1, 0.3)], "id int, energie_kwh double")
    c = spark.createDataFrame([(1, 0.31)], "id int, energie_kwh double")
    assert (
        indicateurs_table(a)["somme_controle"] == indicateurs_table(b)["somme_controle"]
    )
    assert (
        indicateurs_table(a)["somme_controle"] != indicateurs_table(c)["somme_controle"]
    )
