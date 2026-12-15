import json
from datetime import UTC, date, datetime, timedelta

import pytest

from lakehouse.bronze import ingerer
from lakehouse.silver import construire, effacement

pytest.importorskip("pyspark")

DEBUT = datetime(2026, 12, 1, tzinfo=UTC)
PSEUDO_A, PSEUDO_B = "a" * 64, "b" * 64


def liste(spark, *pseudos):
    return spark.createDataFrame([(p,) for p in pseudos], "client_pseudo_id string")


def compteurs(spark, lignes):
    return spark.createDataFrame(
        lignes,
        "compteur_id string, client_pseudo_id string, date_mise_service date, date_resiliation date",
    )


def test_ecarter_clients_retire_les_pseudonymes_de_la_liste(spark):
    clients = spark.createDataFrame(
        [(PSEUDO_A, "residentiel"), (PSEUDO_B, "commercial")],
        "client_pseudo_id string, type_client string",
    )
    reste = effacement.ecarter_clients(clients, liste(spark, PSEUDO_A)).collect()
    assert [r.client_pseudo_id for r in reste] == [PSEUDO_B]


def test_liste_absente_ou_vide_n_ecarte_personne(spark, tmp_path):
    vide = effacement.lire_liste(spark, (tmp_path / "absente").as_posix())
    assert vide.count() == 0


def test_releves_ecartes_seulement_pendant_la_periode_du_contrat(spark):
    effaces = compteurs(
        spark, [("CPT-1", PSEUDO_A, date(2026, 12, 2), date(2026, 12, 3))]
    ).select("compteur_id", "client_pseudo_id", "date_mise_service", "date_resiliation")
    releves = spark.createDataFrame(
        [
            ("CPT-1", datetime(2026, 12, 1, 23, 45)),  # avant le contrat : gardé
            ("CPT-1", datetime(2026, 12, 2, 0, 0)),  # premier jour : écarté
            ("CPT-1", datetime(2026, 12, 3, 23, 45)),  # dernier jour inclus : écarté
            ("CPT-1", datetime(2026, 12, 4, 0, 0)),  # après : gardé
            ("CPT-1", None),  # horodatage inconnu : écarté
            ("CPT-2", datetime(2026, 12, 2, 12, 0)),  # autre compteur : gardé
        ],
        "compteur_id string, mesure_ts timestamp",
    )
    reste = effacement.ecarter_compteurs(releves, effaces, "mesure_ts").collect()
    assert sorted((r.compteur_id, r.mesure_ts) for r in reste if r.mesure_ts) == [
        ("CPT-1", datetime(2026, 12, 1, 23, 45)),
        ("CPT-1", datetime(2026, 12, 4, 0, 0)),
        ("CPT-2", datetime(2026, 12, 2, 12, 0)),
    ]
    assert len(reste) == 3


def test_compteur_en_service_est_ecarte_sans_date_de_fin(spark):
    effaces = compteurs(spark, [("CPT-1", PSEUDO_A, date(2026, 1, 1), None)])
    releves = spark.createDataFrame(
        [("CPT-1", datetime(2030, 1, 1))], "compteur_id string, mesure_ts timestamp"
    )
    assert effacement.ecarter_compteurs(releves, effaces, "mesure_ts").count() == 0


def test_le_lien_compteur_client_survit_a_la_perte_des_donnees_sources(spark, tmp_path):
    memoire = (tmp_path / "memoire").as_posix()
    complets = compteurs(
        spark,
        [
            ("CPT-1", PSEUDO_A, date(2026, 1, 1), None),
            ("CPT-2", PSEUDO_B, date(2026, 1, 1), None),
        ],
    )
    a_ecarter = effacement.compteurs_a_ecarter(
        spark, complets, liste(spark, PSEUDO_A), memoire
    )
    assert [r.compteur_id for r in a_ecarter.collect()] == ["CPT-1"]

    # Le CDC du client a été effacé de Bronze : plus aucun compteur calculable, la liste reste.
    sans_source = compteurs(spark, [])
    apres = effacement.compteurs_a_ecarter(
        spark, sans_source, liste(spark, PSEUDO_A), memoire
    )
    assert [r.compteur_id for r in apres.collect()] == ["CPT-1"]

    # Si le client sort de la liste, ses compteurs ne sont plus écartés.
    sorti = effacement.compteurs_a_ecarter(spark, sans_source, liste(spark), memoire)
    assert sorti.count() == 0


def message(n, compteur, offset):
    mesure = DEBUT + timedelta(minutes=15 * n)
    valeur = {
        "compteur_id": compteur,
        "mesure_ts": mesure.strftime("%Y-%m-%dT%H:%M:%S.000Z"),
        "emission_ts": (mesure + timedelta(minutes=15, seconds=3)).strftime(
            "%Y-%m-%dT%H:%M:%S.000Z"
        ),
        "index_kwh": 1000.0 + n,
        "puissance_kw": 4.0,
        "tension_v": 230.0,
    }
    return (compteur.encode(), json.dumps(valeur).encode(), "releve", 0, offset, DEBUT)


def test_un_rejeu_ne_fait_pas_reapparaitre_un_client_efface(
    spark, tmp_path, monkeypatch
):
    monkeypatch.setenv("BRONZE_ROOT", (tmp_path / "bronze").as_posix())
    monkeypatch.setenv("SILVER_ROOT", (tmp_path / "silver").as_posix())
    lignes = [
        message(i, c, 10 * j + i)
        for j, c in enumerate(["CPT-000001", "CPT-000002"])
        for i in range(6)
    ]
    ingerer.ecrire_lot(
        spark,
        spark.createDataFrame(
            lignes,
            "key binary, value binary, topic string, partition int, offset long, timestamp timestamp",
        ),
    )
    effaces = compteurs(spark, [("CPT-000001", PSEUDO_A, date(2026, 1, 1), None)])
    fin = (DEBUT + timedelta(hours=2)).isoformat()
    # Deux calculs de suite (le second joue le rejeu) : le client effacé reste absent.
    for _ in range(2):
        bilan = construire.construire_releves(
            spark, DEBUT.isoformat(), fin, "replay", 3, effaces
        )
        presents = {
            r.compteur_id
            for r in spark.read.format("delta")
            .load(construire.chemin("silver_releve"))
            .collect()
        }
        assert presents == {"CPT-000002"}
        assert bilan["silver_releve"] == 6
