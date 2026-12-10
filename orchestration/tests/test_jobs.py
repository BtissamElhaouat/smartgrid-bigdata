from datetime import UTC, datetime, timedelta, timezone

import pytest
from smartgrid.jobs import JOBS, construire_commande, fenetre_traitement

FIN = datetime(2026, 12, 11, 14, 37, 12, tzinfo=UTC)
FENETRE = fenetre_traitement(FIN, 3)


def test_fenetre_alignee_sur_l_heure_et_en_utc():
    assert FENETRE.debut_str == "2026-12-11 11:00:00"
    assert FENETRE.fin_str == "2026-12-11 14:00:00"
    # Une heure exprimée dans un autre fuseau est ramenée en UTC.
    f = fenetre_traitement(FIN.astimezone(timezone(timedelta(hours=1))), 1)
    assert f.fin_str == "2026-12-11 14:00:00"
    with pytest.raises(ValueError):
        fenetre_traitement(FIN, 0)


@pytest.mark.parametrize(
    "nom", ["ingestion_verifier", "bronze", "qualite_silver", "silver"]
)
def test_jobs_de_a_simules_en_mock(nom):
    assert JOBS[nom].proprietaire == "A"
    assert construire_commande(nom, FENETRE, {}) is None


def test_job_de_a_sans_commande_en_mode_reel_echoue_clairement():
    with pytest.raises(RuntimeError, match="SMARTGRID_CMD_BRONZE"):
        construire_commande("bronze", FENETRE, {"SMARTGRID_MODE": "reel"})


def test_mode_inconnu_refuse():
    with pytest.raises(ValueError):
        construire_commande("bronze", FENETRE, {"SMARTGRID_MODE": "prod"})


def test_commande_de_a_fournie_par_variable_sans_prefixe():
    env = {
        "SMARTGRID_MODE": "reel",
        "SMARTGRID_CMD_BRONZE": "python -m lakehouse.bronze.job --mode incremental",
        "SMARTGRID_EXEC_PREFIX": "docker exec smartgrid-spark",
    }
    assert construire_commande("bronze", FENETRE, env) == [
        "python",
        "-m",
        "lakehouse.bronze.job",
        "--mode",
        "incremental",
        "--date-debut",
        "2026-12-11 11:00:00",
        "--date-fin",
        "2026-12-11 14:00:00",
    ]


def test_gold_en_mock_avec_prefixe_spark():
    env = {
        "SMARTGRID_EXEC_PREFIX": "docker exec -w /work smartgrid-spark",
        "SMARTGRID_CHEMIN_DELTA": "/data/delta",
    }
    assert construire_commande("gold", FENETRE, env) == [
        "docker",
        "exec",
        "-w",
        "/work",
        "smartgrid-spark",
        "python",
        "-m",
        "analytics.build",
        "--sortie",
        "delta",
        "--chemin-delta",
        "/data/delta",
        "--date-debut",
        "2026-12-11 11:00:00",
        "--date-fin",
        "2026-12-11 14:00:00",
        "--source",
        "mock",
        "--mock-jours",
        "26",
    ]


def test_gold_en_mode_reel_lit_la_silver():
    argv = construire_commande("gold", FENETRE, {"SMARTGRID_MODE": "reel"})
    assert argv[-2:] == ["--source", "silver"]


def test_scoring_a_la_fin_de_la_fenetre_sans_arguments_de_fenetre():
    argv = construire_commande("scoring", FENETRE, {})
    assert argv[:3] == ["python", "-m", "ml.pipeline"]
    assert argv[argv.index("--scoring-ts") + 1] == "2026-12-11 14:00:00"
    assert argv[argv.index("--etape") + 1] == "scoring"
    assert "--date-debut" not in argv
    assert argv[argv.index("--chemin-delta") + 1] == "/work/data/delta"


def test_collecte_appelee_comme_module_du_depot():
    argv = construire_commande("collecte_metriques", FENETRE, {})
    assert argv[:3] == ["python", "-m", "orchestration.plugins.smartgrid.collecteur"]
