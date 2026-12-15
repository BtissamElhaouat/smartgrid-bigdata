from datetime import UTC, datetime

import pytest

pytest.importorskip("pyspark")
pytest.importorskip("great_expectations")

from quality import controles

T0 = datetime(2026, 12, 1, tzinfo=UTC)


def tables(spark, *, mauvais_client=False, releve_duplique=False):
    releves = [("CPT-000001", T0, 1.0, 4.0, 230.0, False)]
    if releve_duplique:
        releves.append(releves[0])
    colonnes_client = "client_pseudo_id string, type_client string"
    clients = [("a" * 64, "residentiel")]
    if mauvais_client:
        colonnes_client += ", email string"
        clients = [("a" * 64, "residentiel", "x@example.com")]
    return {
        "silver_releve": spark.createDataFrame(
            releves,
            "compteur_id string, mesure_ts timestamp, index_kwh double, puissance_kw double, "
            "tension_v double, est_impute boolean",
        ),
        "silver_poste": spark.createDataFrame(
            [("PST-001", "Poste", "centre", 400.0, 33.6, -7.6)],
            "poste_id string, poste_nom string, secteur string, capacite_kva double, "
            "latitude double, longitude double",
        ),
        "silver_client": spark.createDataFrame(clients, colonnes_client),
        "silver_compteur": spark.createDataFrame(
            [("CPT-000001", "PST-001", "a" * 64, T0.date())],
            "compteur_id string, poste_id string, client_pseudo_id string, date_mise_service date",
        ),
        "silver_intervention": spark.createDataFrame(
            [("I1", "CPT-000001", "panne", "ouverte")],
            "intervention_id string, compteur_id string, type_intervention string, statut string",
        ),
    }


def test_tables_conformes_passent(spark, tmp_path):
    bilan = controles.controler(tables(spark), tmp_path)
    attendus = [*controles.TABLES, "aucun_identifiant_direct"]
    assert {n: b["succes"] for n, b in bilan.items()} == dict.fromkeys(attendus, True)
    assert controles.rapport_html(tmp_path).exists()


def test_une_colonne_identifiante_en_silver_fait_echouer_le_controle(spark, tmp_path):
    bilan = controles.controler(tables(spark, mauvais_client=True), tmp_path)
    assert bilan["silver_client"]["succes"] is False
    assert any("columns_to_match_set" in e for e in bilan["silver_client"]["echecs"])


def test_un_doublon_de_cle_fait_echouer_le_controle(spark, tmp_path):
    bilan = controles.controler(tables(spark, releve_duplique=True), tmp_path)
    assert bilan["silver_releve"]["succes"] is False


def test_un_identifiant_direct_en_valeur_est_detecte(spark):
    fuite = spark.createDataFrame([("CLI-000042", "ok")], "note string, autre string")
    assert controles.identifiants_directs({"silver_x": fuite})["succes"] is False
    assert controles.identifiants_directs(
        {"silver_x": spark.createDataFrame([("a" * 64, "ok")], "p string, q string")}
    )["succes"]
