import json
import re

import pytest

from lakehouse.silver import referentiel

pytest.importorskip("pyspark")

SEL = "sel-de-test-0123456789"
COLONNES = "operation string, avant string, apres string, lsn long, _kafka_offset long"


def cdc(spark, lignes):
    return spark.createDataFrame(
        [
            (
                op,
                None if a is None else json.dumps(a),
                None if b is None else json.dumps(b),
                lsn,
                off,
            )
            for op, a, b, lsn, off in lignes
        ],
        COLONNES,
    )


def client(cid, type_client, **perso):
    return {
        "client_id": cid,
        "type_client": type_client,
        "nom": "Alaoui",
        "cin": "ZZ123",
        **perso,
    }


def test_pseudonyme_est_un_hmac_stable_qui_depend_du_sel():
    a = referentiel.pseudonyme(SEL, "CLI-000001")
    assert re.fullmatch(r"[0-9a-f]{64}", a)
    assert a == referentiel.pseudonyme(SEL, "CLI-000001")
    assert a != referentiel.pseudonyme(SEL, "CLI-000002")
    assert a != referentiel.pseudonyme("autre-sel-0123456789", "CLI-000001")
    assert referentiel.pseudonyme(SEL, None) is None


def test_etat_courant_garde_le_dernier_evenement_et_ecarte_les_suppressions(spark):
    flux = cdc(
        spark,
        [
            ("r", None, client("CLI-1", "residentiel"), 10, 0),
            ("u", client("CLI-1", "residentiel"), client("CLI-1", "commercial"), 20, 1),
            ("r", None, client("CLI-2", "residentiel"), 10, 2),
            ("d", client("CLI-2", "residentiel"), None, 30, 3),
            ("r", None, client("CLI-3", "industriel"), 10, 4),
        ],
    )
    etat = {
        r.client_id: r.type_client
        for r in referentiel.etat_courant(flux, "client").collect()
    }
    assert etat == {"CLI-1": "commercial", "CLI-3": "industriel"}


def test_silver_client_ne_contient_aucun_identifiant_direct(spark):
    flux = cdc(
        spark,
        [("r", None, client("CLI-1", "residentiel", email="a@example.com"), 10, 0)],
    )
    silver = referentiel.silver_client(referentiel.etat_courant(flux, "client"), SEL)
    assert silver.columns == ["client_pseudo_id", "type_client"]
    ligne = silver.first()
    assert ligne.client_pseudo_id == referentiel.pseudonyme(SEL, "CLI-1")
    contenu = json.dumps(ligne.asDict())
    assert (
        "CLI-1" not in contenu
        and "Alaoui" not in contenu
        and "example.com" not in contenu
    )


def test_dates_debezium_en_jours_depuis_1970(spark):
    jours = 20_424  # 2025-12-02
    flux = cdc(
        spark,
        [
            (
                "r",
                None,
                {
                    "intervention_id": "I1",
                    "compteur_id": "C1",
                    "type_intervention": "panne",
                    "date_ouverture": jours,
                    "date_cloture": None,
                    "statut": "ouverte",
                },
                1,
                0,
            )
        ],
    )
    ligne = referentiel.etat_courant(flux, "intervention").first()
    assert str(ligne.date_ouverture) == "2025-12-02" and ligne.date_cloture is None


def test_silver_compteur_denormalise_le_contrat_et_pseudonymise_le_titulaire(spark):
    compteurs = cdc(
        spark,
        [
            (
                "r",
                None,
                {
                    "compteur_id": "CPT-1",
                    "contrat_id": "CTR-1",
                    "poste_id": "PST-1",
                    "date_mise_service": 20_000,
                    "date_resiliation": None,
                },
                1,
                0,
            )
        ],
    )
    contrats = cdc(
        spark, [("r", None, {"contrat_id": "CTR-1", "client_id": "CLI-1"}, 1, 0)]
    )
    silver = referentiel.silver_compteur(
        referentiel.etat_courant(compteurs, "compteur"),
        referentiel.etat_courant(contrats, "contrat"),
        SEL,
    )
    assert silver.columns == [
        "compteur_id",
        "poste_id",
        "client_pseudo_id",
        "date_mise_service",
        "date_resiliation",
    ]
    assert silver.first().client_pseudo_id == referentiel.pseudonyme(SEL, "CLI-1")


def test_sel_trop_court_refuse(monkeypatch):
    monkeypatch.setenv("PSEUDONYME_SEL", "changer_moi")
    with pytest.raises(RuntimeError, match="PSEUDONYME_SEL"):
        referentiel.sel_pseudonymisation()
