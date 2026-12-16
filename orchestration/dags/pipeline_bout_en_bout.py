"""DAG horaire de bout en bout : Bronze → vérification → Silver → qualité → Gold → scoring → métriques.

Les quatre premières tâches appellent les jobs de A (contrat C-05, variables SMARTGRID_CMD_*).
Silver tourne sans contrôle (`--sans-controle`) : les contrôles Great Expectations sont la tâche
suivante, et leur code 2 arrête le DAG avant la Gold sans nouvelle tentative.
"""

from __future__ import annotations

try:
    from airflow.sdk import DAG
except ImportError:  # Airflow 2
    from airflow import DAG

from smartgrid.dag_commun import ARGUMENTS_PAR_DEFAUT, DEBUT, parametres, tache

with DAG(
    dag_id="smartgrid_bout_en_bout",
    description="Relevés → Bronze → Silver → Gold → prévisions à 24 h → métriques",
    schedule="@hourly",
    start_date=DEBUT,
    catchup=False,  # le rattrapage d'historique passe par le rejeu Kappa (phase 10)
    max_active_runs=1,  # deux runs simultanés écriraient les mêmes fenêtres Delta
    default_args=ARGUMENTS_PAR_DEFAUT,
    params=parametres(),
    tags=["smartgrid", "phase7"],
    doc_md=__doc__,
) as dag:
    (
        tache("bronze")
        >> tache("ingestion_verifier")
        >> tache("silver")
        >> tache("qualite_silver")
        >> tache("gold")
        >> tache("scoring")
        >> tache("collecte_metriques")
    )
