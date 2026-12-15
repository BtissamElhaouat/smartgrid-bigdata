import hashlib
import hmac
from datetime import date

import pytest

from governance.catalogue.outil import charger
from governance.rgpd.effacement import (
    TABLE_LIEN,
    Periode,
    operations,
    periode_contrat,
    plan_texte,
    pseudonymiser,
    tables_a_effacer,
)

PSEUDO = pseudonymiser("CLI-000123", "sel")
PERIODES = [
    Periode("CPT-000010", date(2025, 1, 1), date(2026, 6, 1)),
    Periode("CPT-000011", date(2026, 6, 1), None),
]


@pytest.fixture(scope="module")
def ops():
    return {
        o.table: o
        for o in operations(charger(), "s3a://lake", "CLI-000123", PSEUDO, PERIODES)
    }


def test_pseudonymisation_hmac_sha256():
    attendu = hmac.new(b"sel", b"CLI-000123", hashlib.sha256).hexdigest()
    assert PSEUDO == attendu and len(PSEUDO) == 64
    assert pseudonymiser("CLI-000123", "autre_sel") != PSEUDO
    with pytest.raises(ValueError):
        pseudonymiser("CLI-000123", "")


def test_toutes_les_couches_du_lac_sont_purgees(ops):
    assert set(ops) == {
        "bronze_kafka_releve",
        "bronze_cdc_client",
        "bronze_cdc_contrat",
        "silver_releve",
        "silver_quarantaine_releve",
        "silver_compteur",
        "silver_client",
        "gold_profil_conso_client",
    }


def test_les_sources_et_la_liste_d_effacement_ne_sont_pas_purgees():
    noms = {t.nom for t in tables_a_effacer(charger())}
    assert not any(n.startswith(("postgres.", "kafka.")) for n in noms)
    assert "silver_effacement_client" not in noms


def test_releves_bornes_a_la_periode_de_chaque_compteur(ops):
    p = ops["silver_releve"].predicat
    assert (
        "compteur_id = 'CPT-000010' AND mesure_ts >= '2025-01-01' AND mesure_ts < '2026-06-01'"
        in p
    )
    assert (
        "compteur_id = 'CPT-000011' AND mesure_ts >= '2026-06-01' AND mesure_ts < '9999-12-31'"
        in p
    )
    assert ops["silver_releve"].chemin == "s3a://lake/silver/silver_releve"


def test_pii_bronze_cherchee_dans_avant_et_apres(ops):
    p = ops["bronze_cdc_client"].predicat
    assert (
        "'$.client_id'" in p and "avant" in p and "apres" in p and "'CLI-000123'" in p
    )


def test_tables_silver_et_gold_par_pseudonyme(ops):
    for nom in ("silver_client", "silver_compteur", "gold_profil_conso_client"):
        assert ops[nom].predicat == f"client_pseudo_id = '{PSEUDO}'"


def test_sans_compteur_pas_de_delete_de_releves():
    noms = {o.table for o in operations(charger(), "s3a://lake", "CLI-1", PSEUDO, [])}
    assert "silver_releve" not in noms and "silver_client" in noms


@pytest.mark.parametrize("mauvais", ["CLI-1' OR '1'='1", "a b", ""])
def test_injection_sql_refusee(mauvais):
    with pytest.raises(ValueError):
        operations(charger(), "s3a://lake", mauvais, PSEUDO, [])


def test_plan_contient_vacuum_et_verification(ops):
    texte = plan_texte(list(ops.values()), PSEUDO, PERIODES, 0)
    assert texte.count("DELETE FROM") == 8
    assert texte.count("RETAIN 0 HOURS") == 8
    assert texte.count("SELECT COUNT(*)") == 8
    assert PSEUDO[:12] in texte and "CLI-000123" in texte


def test_periode_inclut_le_jour_de_resiliation_comme_silver():
    p = periode_contrat("CPT-000010", date(2025, 1, 1), date(2026, 5, 31))
    assert p == Periode("CPT-000010", date(2025, 1, 1), date(2026, 6, 1))
    assert periode_contrat("CPT-000011", date(2026, 6, 1), None).fin is None


def test_lien_compteur_client_conserve_et_jamais_purge():
    cat = charger()
    lien = cat.table(TABLE_LIEN)
    assert lien.conservation and not lien.effacement
    assert TABLE_LIEN not in {t.nom for t in tables_a_effacer(cat)}


def test_inscription_annoncee_avant_les_suppressions(ops):
    texte = plan_texte(list(ops.values()), PSEUDO, PERIODES, 0)
    assert texte.index(TABLE_LIEN) < texte.index("DELETE FROM")
