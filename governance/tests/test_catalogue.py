from dataclasses import replace

import pytest

from governance.catalogue.outil import PAGE, charger, page_markdown, verifier


@pytest.fixture(scope="module")
def cat():
    return charger()


def test_catalogue_conforme(cat):
    assert verifier(cat) == []


def test_page_a_jour(cat):
    # La page committée doit être régénérée après chaque modification du YAML.
    assert PAGE.read_text(encoding="utf-8") == page_markdown(cat)


def test_aucune_pii_apres_la_bronze(cat):
    for t in cat.tables:
        if t.couche not in ("source", "bronze"):
            assert "pii" not in t.colonnes.values(), t.nom


def test_toutes_les_tables_de_b_sont_cataloguees(cat):
    noms = {t.nom for t in cat.tables}
    for attendu in (
        "gold_dim_poste",
        "gold_dim_temps",
        "gold_fact_conso_horaire",
        "gold_fact_charge_poste_horaire",
        "gold_fact_surcharge",
        "gold_profil_conso_client",
        "gold_cube_charge",
        "ml_results",
    ):
        assert attendu in noms


def _avec(cat, nom, **changements):
    tables = [replace(t, **changements) if t.nom == nom else t for t in cat.tables]
    return replace(cat, tables=tables)


def test_regle_pii_en_gold_detectee(cat):
    t = cat.table("gold_dim_poste")
    cassé = _avec(cat, "gold_dim_poste", colonnes={**t.colonnes, "email": "pii"})
    assert any("EN CLAIR" in e for e in verifier(cassé))


def test_regle_nom_pseudonyme(cat):
    t = cat.table("silver_client")
    cassé = _avec(
        cat, "silver_client", colonnes={**t.colonnes, "client_hash": "pseudonyme"}
    )
    assert any("_pseudo_id" in e for e in verifier(cassé))


def test_regle_effacement_obligatoire_au_niveau_client(cat):
    cassé = _avec(cat, "gold_profil_conso_client", effacement=None)
    assert any("sans règle d'effacement" in e for e in verifier(cassé))


def test_regle_lignage(cat):
    cassé = _avec(cat, "ml_results", sources=("table_fantome",))
    assert any("lignage rompu" in e for e in verifier(cassé))


def test_regle_traitement_rgpd(cat):
    cassé = _avec(cat, "silver_releve", traitement=None)
    assert any("registre RGPD" in e for e in verifier(cassé))


def test_regle_prefixe_de_couche(cat):
    cassé = _avec(cat, "ml_results", couche="gold")
    assert any("gold_" in e for e in verifier(cassé))
