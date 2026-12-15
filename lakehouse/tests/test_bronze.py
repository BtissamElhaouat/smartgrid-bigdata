import json
from datetime import UTC, datetime

import pytest

from lakehouse.bronze import ingerer, tables

pytest.importorskip("pyspark")


def messages(spark, lignes):
    """Messages au format du connecteur Kafka de Spark : (clé, valeur, topic, partition, offset)."""
    horodatage = datetime(2026, 12, 1, tzinfo=UTC)
    return spark.createDataFrame(
        [
            (
                None if cle is None else cle.encode(),
                None if valeur is None else valeur.encode(),
                topic,
                partition,
                offset,
                horodatage,
            )
            for cle, valeur, topic, partition, offset in lignes
        ],
        "key binary, value binary, topic string, partition int, offset long, timestamp timestamp",
    )


RELEVE = {
    "compteur_id": "CPT-000001",
    "mesure_ts": "2026-12-01T00:00:00.000Z",
    "emission_ts": "2026-12-01T00:15:05.000Z",
    "index_kwh": 12.5,
    "puissance_kw": 1.2,
    "tension_v": 231.0,
}


def cdc(operation, avant, apres, ts_ms=1_764_547_200_000, lsn=100):
    return json.dumps(
        {
            "before": avant,
            "after": apres,
            "source": {"ts_ms": ts_ms, "lsn": lsn, "table": "client"},
            "op": operation,
            "ts_ms": ts_ms + 5,
        }
    )


def lire(spark, base, table):
    return spark.read.format("delta").load(tables.chemin(table, base))


@pytest.fixture
def base(tmp_path):
    return tmp_path.as_posix()


def test_releve_garde_le_message_et_ses_champs(spark, base):
    valeur = json.dumps(RELEVE)
    lot = messages(spark, [("CPT-000001", valeur, "releve", 2, 7)])
    assert ingerer.ecrire_lot(spark, lot, base) == {"bronze_kafka_releve": 1}
    ligne = lire(spark, base, "bronze_kafka_releve").first()
    assert ligne.valeur_brute == valeur
    assert ligne.cle == "CPT-000001"
    assert ligne.compteur_id == "CPT-000001"
    assert ligne.mesure_ts == datetime(2026, 12, 1, tzinfo=UTC).replace(tzinfo=None)
    assert ligne.puissance_kw == 1.2
    assert (ligne._kafka_partition, ligne._kafka_offset) == (2, 7)
    assert ligne._source == "releve"
    assert ligne._ingest_ts is not None


def test_message_illisible_est_conserve_sans_champs(spark, base):
    lot = messages(spark, [("CPT-000009", "pas du json", "releve", 0, 0)])
    ingerer.ecrire_lot(spark, lot, base)
    ligne = lire(spark, base, "bronze_kafka_releve").first()
    assert ligne.valeur_brute == "pas du json"
    assert ligne.compteur_id is None and ligne.mesure_ts is None


def test_doublon_de_la_source_est_conserve(spark, base):
    valeur = json.dumps(RELEVE)
    lot = messages(
        spark,
        [
            ("CPT-000001", valeur, "releve", 0, 1),
            ("CPT-000001", valeur, "releve", 0, 2),
        ],
    )
    ingerer.ecrire_lot(spark, lot, base)
    assert lire(spark, base, "bronze_kafka_releve").count() == 2


def test_rejouer_un_lot_n_ajoute_rien(spark, base):
    valeur = json.dumps(RELEVE)
    lot = messages(
        spark,
        [
            ("CPT-000001", valeur, "releve", 0, 1),
            ("CPT-000002", valeur, "releve", 1, 1),
        ],
    )
    ingerer.ecrire_lot(spark, lot, base)
    ingerer.ecrire_lot(spark, lot, base)
    suite = messages(spark, [("CPT-000001", valeur, "releve", 0, 2)])
    ingerer.ecrire_lot(spark, suite, base)
    ingerer.ecrire_lot(
        spark, lot, base
    )  # rejeu partiel : seuls les nouveaux offsets entrent
    assert lire(spark, base, "bronze_kafka_releve").count() == 3


def test_cdc_modification_garde_avant_et_apres(spark, base):
    avant = {"client_id": "CLI-1", "type_client": "residentiel"}
    apres = {"client_id": "CLI-1", "type_client": "commercial"}
    lot = messages(
        spark,
        [("{}", cdc("u", avant, apres), "smartgrid.public.client", 0, 4)],
    )
    assert ingerer.ecrire_lot(spark, lot, base) == {"bronze_cdc_client": 1}
    ligne = lire(spark, base, "bronze_cdc_client").first()
    assert ligne.operation == "u"
    assert json.loads(ligne.avant)["type_client"] == "residentiel"
    assert json.loads(ligne.apres)["type_client"] == "commercial"
    assert ligne.lsn == 100
    assert ligne.evenement_ts == datetime(2025, 12, 1)


def test_cdc_creation_sans_avant(spark, base):
    apres = {"client_id": "CLI-2", "type_client": "industriel"}
    lot = messages(
        spark, [("{}", cdc("c", None, apres), "smartgrid.public.client", 0, 5)]
    )
    ingerer.ecrire_lot(spark, lot, base)
    ligne = lire(spark, base, "bronze_cdc_client").first()
    assert ligne.avant is None
    assert json.loads(ligne.apres)["client_id"] == "CLI-2"


def test_un_lot_mixte_va_dans_plusieurs_tables(spark, base):
    lot = messages(
        spark,
        [
            ("CPT-000001", json.dumps(RELEVE), "releve", 0, 0),
            (
                "{}",
                cdc("r", None, {"poste_id": "PST-001"}),
                "smartgrid.public.poste",
                0,
                0,
            ),
            ("x", "{}", "autre_topic", 0, 0),
        ],
    )
    assert ingerer.ecrire_lot(spark, lot, base) == {
        "bronze_cdc_poste": 1,
        "bronze_kafka_releve": 1,
    }
