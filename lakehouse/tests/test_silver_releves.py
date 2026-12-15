from datetime import UTC, datetime, timedelta

import pytest

from lakehouse.silver import releves

pytest.importorskip("pyspark")

DEBUT = datetime(2026, 12, 1, tzinfo=UTC)
COLONNES = (
    "cle string, valeur_brute string, compteur_id string, mesure_ts timestamp, "
    "emission_ts timestamp, index_kwh double, puissance_kw double, tension_v double, "
    "_kafka_partition int, _kafka_offset long"
)


def pas(n):
    return DEBUT + timedelta(minutes=15 * n)


def ligne(
    n,
    index,
    puissance,
    compteur="CPT-000001",
    tension=230.0,
    offset=None,
    emission=None,
):
    mesure = pas(n)
    return (
        compteur,
        compteur,
        compteur,
        mesure,
        emission or mesure + timedelta(minutes=15, seconds=5),
        index,
        puissance,
        tension,
        0,
        offset if offset is not None else n,
    )


def lire(spark, lignes):
    return spark.createDataFrame(lignes, COLONNES)


def motifs(rejets):
    return {(r.compteur_id, r._kafka_offset): r.motif for r in rejets.collect()}


def serie(n=8, compteur="CPT-000001", depart=100):
    """Puissance constante de 4 kW : l'index gagne 1 kWh par pas."""
    return [ligne(i, 1000.0 + i, 4.0, compteur, offset=depart + i) for i in range(n)]


def test_serie_propre_ne_perd_rien(spark):
    valides, rejets = releves.classer(lire(spark, serie()))
    assert valides.count() == 8 and rejets.count() == 0


@pytest.mark.parametrize(
    ("modif", "motif"),
    [
        ({"compteur": "XYZ"}, "compteur_invalide"),
        ({"puissance": None}, "champ_manquant"),
        ({"puissance": -1.0}, "puissance_hors_plage"),
        ({"puissance": 900.0}, "puissance_hors_plage"),
        ({"tension": 80.0}, "tension_hors_plage"),
        ({"index": -5.0}, "index_negatif"),
    ],
)
def test_regles_de_forme(spark, modif, motif):
    base = {
        "compteur": "CPT-000001",
        "index": 1000.0,
        "puissance": 4.0,
        "tension": 230.0,
    }
    base.update(modif)
    mauvaise = ligne(
        0, base["index"], base["puissance"], base["compteur"], base["tension"]
    )
    valides, rejets = releves.classer(lire(spark, [mauvaise]))
    assert valides.count() == 0
    assert [r.motif for r in rejets.collect()] == [motif]


def test_horodatage_non_aligne_et_emission_avant_mesure(spark):
    decale = list(ligne(0, 1000.0, 4.0))
    decale[3] = DEBUT + timedelta(minutes=7)
    futur = ligne(1, 1001.0, 4.0, emission=pas(1) - timedelta(minutes=1), offset=2)
    _, rejets = releves.classer(lire(spark, [tuple(decale), futur]))
    assert sorted(r.motif for r in rejets.collect()) == [
        "emission_incoherente",
        "horodatage_non_aligne",
    ]


def test_message_illisible_part_en_quarantaine(spark):
    vide = (None, "pas du json", None, None, None, None, None, None, 0, 0)
    _, rejets = releves.classer(lire(spark, [vide]))
    assert [r.motif for r in rejets.collect()] == ["champ_manquant"]


def test_doublon_garde_la_premiere_emission(spark):
    tot = ligne(1, 1001.0, 4.0, offset=50)
    tard = ligne(1, 1001.0, 4.0, offset=51, emission=pas(1) + timedelta(hours=5))
    lignes = [ligne(0, 1000.0, 4.0, offset=49), tard, tot]
    valides, rejets = releves.classer(lire(spark, lignes))
    assert valides.count() == 2
    assert motifs(rejets) == {("CPT-000001", 51): "doublon"}


def test_index_qui_recule_est_rejete_mais_pas_le_suivant(spark):
    lignes = serie(6)
    lignes[3] = ligne(3, 500.0, 4.0, offset=103)  # recule
    valides, rejets = releves.classer(lire(spark, lignes))
    assert motifs(rejets) == {("CPT-000001", 103): "index_decroissant"}
    assert valides.count() == 5


def test_pic_de_puissance_est_rejete(spark):
    lignes = serie(6)
    lignes[3] = ligne(3, 1003.0, 16.0, offset=103)  # x4, index inchangé
    _, rejets = releves.classer(lire(spark, lignes))
    assert motifs(rejets) == {("CPT-000001", 103): "pic_puissance"}


def test_vrai_pic_de_consommation_est_garde(spark):
    """La puissance et l'index montent ensemble : ce n'est pas une anomalie."""
    lignes = serie(4)
    lignes += [
        ligne(4, 1003.0 + 4.0, 16.0, offset=104),
        ligne(5, 1008.0, 4.0, offset=105),
    ]
    _, rejets = releves.classer(lire(spark, lignes))
    assert rejets.count() == 0


def test_imputation_comble_un_trou_court_par_interpolation(spark):
    lignes = [x for x in serie(8) if x[9] not in (103, 104)]
    valides, _ = releves.classer(lire(spark, lignes))
    silver = releves.imputer(valides)
    lignes_silver = {r.mesure_ts: r for r in silver.collect()}
    assert len(lignes_silver) == 8
    manque = lignes_silver[pas(3).replace(tzinfo=None)]
    assert manque.est_impute is True
    assert manque.index_kwh == pytest.approx(1003.0)
    assert manque.puissance_kw == pytest.approx(4.0)
    assert manque.tension_v == 230.0
    assert sum(r.est_impute for r in lignes_silver.values()) == 2


def test_un_trou_long_reste_un_trou(spark):
    lignes = [serie(12)[0], *serie(12)[7:]]  # 6 pas manquants d'affilée
    valides, _ = releves.classer(lire(spark, lignes))
    silver = releves.imputer(valides)
    assert silver.count() == len(lignes)
    assert silver.filter("est_impute").count() == 0


def test_colonnes_de_silver_sont_celles_de_c04(spark):
    valides, _ = releves.classer(lire(spark, serie()))
    assert releves.imputer(valides).columns == [
        "compteur_id",
        "mesure_ts",
        "index_kwh",
        "puissance_kw",
        "tension_v",
        "est_impute",
    ]
