"""Éléments communs aux DAG du projet (compatibles Airflow 3.x et 2.10+)."""

from __future__ import annotations

from datetime import datetime, timedelta

try:
    from airflow.sdk import Param
except ImportError:  # Airflow 2
    from airflow.models.param import Param

try:
    from airflow.providers.standard.operators.python import PythonOperator
except ImportError:  # Airflow 2
    from airflow.operators.python import PythonOperator

from .jobs import JOBS
from .metriques import rappel_echec, rappel_succes
from .taches import FENETRE_DEFAUT_H, lancer_job

# Avant les données du générateur (05/10/2026), pour pouvoir lancer un run sur l'historique
# (`airflow dags test ... 2026-11-30`). Sans effet sur la planification : catchup=False.
DEBUT = datetime(2026, 10, 1)

ARGUMENTS_PAR_DEFAUT = {
    "owner": "B (Btissam)",
    "retries": 2,  # erreurs techniques (code 1) seulement : le code 2 ne réessaie pas
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=45),
    "on_success_callback": rappel_succes,
    "on_failure_callback": rappel_echec,
}


def parametres(fenetre_h: int = FENETRE_DEFAUT_H) -> dict:
    return {
        "fenetre_h": Param(
            fenetre_h,
            type="integer",
            minimum=1,
            maximum=24 * 90,
            description=(
                "Heures retraitées, terminées à la fin de l'intervalle. 49 h absorbent les "
                "relevés en retard (jusqu'à 48 h, C-02) ; 720 h (30 jours) initialisent la Gold."
            ),
        )
    }


def tache(nom: str) -> PythonOperator:
    job = JOBS[nom]
    return PythonOperator(
        task_id=nom,
        python_callable=lancer_job,
        op_kwargs={"nom": nom},
        doc_md=f"**{job.description}** (propriétaire : {job.proprietaire}).",
    )
