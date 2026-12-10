"""DAG horaire de bout en bout : ingestion → qualité → Silver → Gold → scoring → supervision.

Les quatre premières tâches appellent les jobs de A (contrat C-05). Tant que C-05 n'est pas
figé et que SMARTGRID_MODE vaut `mock`, elles sont simulées et la Gold est construite sur
les données simulées d'analytics/.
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
        tache("ingestion_verifier")
        >> tache("bronze")
        >> tache("qualite_silver")
        >> tache("silver")
        >> tache("gold")
        >> tache("scoring")
        >> tache("collecte_metriques")
    )
