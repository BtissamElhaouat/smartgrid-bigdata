import json
from datetime import UTC, datetime, timedelta

import pytest

from lakehouse.bronze import ingerer
from lakehouse.silver import construire

pytest.importorskip("pyspark")

DEBUT = datetime(2026, 12, 1, tzinfo=UTC)


def message(n, index, puissance, offset, compteur="CPT-000001"):
    mesure = DEBUT + timedelta(minutes=15 * n)
    valeur = {
        "compteur_id": compteur,
        "mesure_ts": mesure.strftime("%Y-%m-%dT%H:%M:%S.000Z"),
        "emission_ts": (mesure + timedelta(minutes=15, seconds=3)).strftime(
            "%Y-%m-%dT%H:%M:%S.000Z"
        ),
        "index_kwh": index,
        "puissance_kw": puissance,
        "tension_v": 230.0,
    }
    return (compteur.encode(), json.dumps(valeur).encode(), "releve", 0, offset, DEBUT)


def lot(spark, lignes):
    return spark.createDataFrame(
        lignes,
        "key binary, value binary, topic string, partition int, offset long, timestamp timestamp",
    )


@pytest.fixture
def racines(tmp_path, monkeypatch):
    monkeypatch.setenv("BRONZE_ROOT", (tmp_path / "bronze").as_posix())
    monkeypatch.setenv("SILVER_ROOT", (tmp_path / "silver").as_posix())
    return tmp_path


def silver(spark):
    return {
        r.mesure_ts.replace(tzinfo=UTC): r
        for r in spark.read.format("delta")
        .load(construire.chemin("silver_releve"))
        .collect()
    }


def lancer(spark):
    fin = (DEBUT + timedelta(hours=2)).isoformat()
    return construire.construire_releves(spark, DEBUT.isoformat(), fin, "replay", 3)


def test_un_releve_en_retard_remplace_la_valeur_imputee(spark, racines):
    lignes = [message(i, 1000.0 + i, 4.0, i) for i in range(8) if i != 3]
    ingerer.ecrire_lot(spark, lot(spark, lignes))

    bilan = lancer(spark)
    avant = silver(spark)
    assert bilan["silver_releve"] == 8 and bilan["quarantaine"] == 0
    assert avant[DEBUT + timedelta(minutes=45)].est_impute is True

    # Le relevé manquant arrive après coup, avec un offset postérieur.
    ingerer.ecrire_lot(spark, lot(spark, [message(3, 1003.0, 4.0, 99)]))
    lancer(spark)
    apres = silver(spark)
    assert len(apres) == 8
    assert not any(r.est_impute for r in apres.values())


def test_rejouer_la_meme_fenetre_ne_change_rien(spark, racines):
    lignes = [message(i, 1000.0 + i, 4.0, i) for i in range(8)]
    lignes.append(message(2, 1002.0, 4.0, 50))  # doublon -> quarantaine
    ingerer.ecrire_lot(spark, lot(spark, lignes))
    premier = lancer(spark)
    second = lancer(spark)
    assert premier == second
    assert second["silver_releve"] == 8 and second["quarantaine"] == 1
    quarantaine = spark.read.format("delta").load(
        construire.chemin("silver_quarantaine_releve")
    )
    assert [r.motif for r in quarantaine.collect()] == ["doublon"]


def test_une_fenetre_ne_touche_pas_aux_autres(spark, racines):
    jour_suivant = [message(96 + i, 2000.0 + i, 4.0, 200 + i) for i in range(4)]
    ingerer.ecrire_lot(
        spark,
        lot(spark, [message(i, 1000.0 + i, 4.0, i) for i in range(4)] + jour_suivant),
    )
    construire.construire_releves(
        spark, DEBUT.isoformat(), (DEBUT + timedelta(days=2)).isoformat(), "replay", 3
    )
    construire.construire_releves(
        spark, DEBUT.isoformat(), (DEBUT + timedelta(days=1)).isoformat(), "replay", 3
    )
    assert len(silver(spark)) == 8
