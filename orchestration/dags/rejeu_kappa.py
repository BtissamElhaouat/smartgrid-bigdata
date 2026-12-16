"""DAG manuel de rejeu Kappa : rejeu du journal Kafka (A) → Gold → scoring → métriques.

Après un correctif de règle, A rejoue le journal vers Bronze et Silver (C-05, job REJEU) ;
ce DAG recalcule ensuite la Gold sur la même fenêtre, rescore et publie les métriques.
À déclencher à la main avec la fenêtre voulue, par exemple `{"fenetre_h": 720}` (30 jours).
"""

from __future__ import annotations

try:
    from airflow.sdk import DAG
except ImportError:  # Airflow 2
    from airflow import DAG

from smartgrid.dag_commun import ARGUMENTS_PAR_DEFAUT, DEBUT, parametres, tache

with DAG(
    dag_id="rejeu_kappa",
    description="Rejeu Kafka → Bronze → Silver (A), puis Gold → scoring → métriques (B)",
    schedule=None,  # déclenchement manuel uniquement
    start_date=DEBUT,
    catchup=False,
    max_active_runs=1,
    default_args=ARGUMENTS_PAR_DEFAUT,
    params=parametres(fenetre_h=720),
    tags=["smartgrid", "phase7", "kappa"],
    doc_md=__doc__,
) as dag:
    tache("rejeu") >> tache("gold") >> tache("scoring") >> tache("collecte_metriques")
