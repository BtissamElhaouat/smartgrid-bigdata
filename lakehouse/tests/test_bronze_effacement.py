import json
from datetime import date

import pytest

from lakehouse.bronze import ingerer, tables
from lakehouse.silver import effacement, referentiel

pytest.importorskip("pyspark")

from lakehouse.tests.test_bronze import RELEVE, cdc, lire, messages

SEL = "sel-de-test-0123456789"
PSEUDO = referentiel.pseudonyme(SEL, "CLI-000001")


@pytest.fixture
def racines(tmp_path, monkeypatch):
    monkeypatch.setenv("PSEUDONYME_SEL", SEL)
    monkeypatch.setenv("SILVER_ROOT", (tmp_path / "silver").as_posix())
    return (tmp_path / "bronze").as_posix()


def effacer(spark):
    """Inscrit CLI-000001 et son compteur CPT-000001, comme le script d'effacement de B."""
    spark.createDataFrame([(PSEUDO,)], "client_pseudo_id string").write.format(
        "delta"
    ).mode("overwrite").save(effacement.chemin(effacement.TABLE_LISTE))
    spark.createDataFrame(
        [("CPT-000001", PSEUDO, date(2026, 1, 1), None)],
        "compteur_id string, client_pseudo_id string, date_mise_service date, date_resiliation date",
    ).write.format("delta").mode("overwrite").save(
        effacement.chemin(effacement.TABLE_COMPTEURS)
    )


def lot_mixte(spark):
    client1 = {"client_id": "CLI-000001", "nom": "Alaoui"}
    client2 = {"client_id": "CLI-000002", "nom": "Idrissi"}
    contrat = {"contrat_id": "CTR-1", "client_id": "CLI-000001"}
    autre_releve = {**RELEVE, "compteur_id": "CPT-000002"}
    return messages(
        spark,
        [
            ("{}", cdc("c", None, client1), "smartgrid.public.client", 0, 0),
            ("{}", cdc("c", None, client2), "smartgrid.public.client", 0, 1),
            ("{}", cdc("d", contrat, None), "smartgrid.public.contrat", 0, 0),
            (
                "{}",
                cdc("r", None, {"poste_id": "PST-001"}),
                "smartgrid.public.poste",
                0,
                0,
            ),
            ("CPT-000001", json.dumps(RELEVE), "releve", 0, 0),
            ("CPT-000002", json.dumps(autre_releve), "releve", 0, 1),
        ],
    )


def test_sans_effacement_bronze_reste_la_copie_de_kafka(spark, racines):
    ecrites = ingerer.ecrire_lot(spark, lot_mixte(spark), racines)
    assert ecrites == {
        "bronze_cdc_client": 2,
        "bronze_cdc_contrat": 1,
        "bronze_cdc_poste": 1,
        "bronze_kafka_releve": 2,
    }


def test_un_rejeu_ne_reecrit_pas_le_client_efface(spark, racines):
    effacer(spark)
    ecrites = ingerer.ecrire_lot(spark, lot_mixte(spark), racines)
    assert ecrites["bronze_cdc_client"] == 1
    assert ecrites["bronze_cdc_contrat"] == 0  # même une suppression porte le client_id
    assert ecrites["bronze_cdc_poste"] == 1
    assert ecrites["bronze_kafka_releve"] == 1
    clients = [r.apres for r in lire(spark, racines, "bronze_cdc_client").collect()]
    assert (
        len(clients) == 1 and "CLI-000002" in clients[0] and "Alaoui" not in clients[0]
    )
    releves = lire(spark, racines, "bronze_kafka_releve").collect()
    assert [r.compteur_id for r in releves] == ["CPT-000002"]
    assert not (
        spark._jvm.java.io.File(tables.chemin("bronze_cdc_contrat", racines)).exists()
    )


def test_filtrer_refuse_de_continuer_sans_sel(spark, racines, monkeypatch):
    effacer(spark)
    monkeypatch.delenv("PSEUDONYME_SEL")
    with pytest.raises(RuntimeError, match="PSEUDONYME_SEL"):
        ingerer.ecrire_lot(spark, lot_mixte(spark), racines)


def test_silver_compteur_sans_titulaire_d_un_compteur_efface_est_ecarte(spark):
    compteurs = spark.createDataFrame(
        [("CPT-1", None), ("CPT-2", None), ("CPT-3", PSEUDO), ("CPT-4", "b" * 64)],
        "compteur_id string, client_pseudo_id string",
    )
    liste = spark.createDataFrame([(PSEUDO,)], "client_pseudo_id string")
    effaces = spark.createDataFrame([("CPT-1",)], "compteur_id string")
    reste = effacement.ecarter_du_referentiel(compteurs, liste, effaces).collect()
    assert sorted(r.compteur_id for r in reste) == ["CPT-2", "CPT-4"]
