"""Chargement des DAG dans un vrai Airflow (image orchestration/docker/Dockerfile.tests)."""

from pathlib import Path

import pytest

pytest.importorskip("airflow")

try:
    from airflow.dag_processing.dagbag import DagBag
except ImportError:  # Airflow < 3.1
    from airflow.models import DagBag

DAGS = Path(__file__).resolve().parents[1] / "dags"


@pytest.fixture(scope="module")
def dagbag():
    # Exemples d'Airflow désactivés par AIRFLOW__CORE__LOAD_EXAMPLES=False (image de test).
    return DagBag(dag_folder=str(DAGS))


def test_aucune_erreur_d_import(dagbag):
    assert dagbag.import_errors == {}
    assert set(dagbag.dag_ids) == {
        "smartgrid_bout_en_bout",
        "smartgrid_entrainement",
        "rejeu_kappa",
    }


def _chaine(dag):
    """Ordre des tâches, en vérifiant que le DAG est une chaîne simple."""
    racines = [t for t in dag.tasks if not t.upstream_list]
    assert len(racines) == 1
    ordre, t = [], racines[0]
    while True:
        ordre.append(t.task_id)
        assert len(t.downstream_list) <= 1
        if not t.downstream_list:
            return ordre
        t = t.downstream_list[0]


def test_ordre_bout_en_bout(dagbag):
    assert _chaine(dagbag.dags["smartgrid_bout_en_bout"]) == [
        "bronze",
        "ingestion_verifier",
        "silver",
        "qualite_silver",
        "gold",
        "scoring",
        "collecte_metriques",
    ]


def test_ordre_entrainement(dagbag):
    assert _chaine(dagbag.dags["smartgrid_entrainement"]) == [
        "gold",
        "entrainement",
        "scoring",
        "collecte_metriques",
    ]


def test_ordre_rejeu(dagbag):
    assert _chaine(dagbag.dags["rejeu_kappa"]) == [
        "rejeu",
        "gold",
        "scoring",
        "collecte_metriques",
    ]
    assert getattr(dagbag.dags["rejeu_kappa"], "schedule_interval", None) is None


@pytest.mark.parametrize(
    "dag_id", ["smartgrid_bout_en_bout", "smartgrid_entrainement", "rejeu_kappa"]
)
def test_reglages_communs(dagbag, dag_id):
    dag = dagbag.dags[dag_id]
    assert dag.catchup is False
    assert dag.max_active_runs == 1
    assert "fenetre_h" in dag.params
    for t in dag.tasks:
        assert t.retries == 2
        assert t.on_failure_callback and t.on_success_callback
