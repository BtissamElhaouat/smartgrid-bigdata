"""DAG quotidien : réentraîne le modèle de prévision, puis rescore et publie les métriques.

Il sert aussi à l'initialisation : le déclencher une fois avec `{"fenetre_h": 720}`
construit 30 jours de Gold, entraîne et promeut un premier modèle `champion`, sans lequel
le scoring horaire du DAG smartgrid_bout_en_bout ne peut pas tourner.
"""

from __future__ import annotations

try:
    from airflow.sdk import DAG
except ImportError:  # Airflow 2
    from airflow import DAG

from smartgrid.dag_commun import ARGUMENTS_PAR_DEFAUT, DEBUT, parametres, tache

with (
    DAG(
        dag_id="smartgrid_entrainement",
        description="Gold (24 h) → entraînement MLflow → scoring → métriques",
        schedule="30 2 * * *",  # 02:30 UTC (= heure locale au Maroc), hors pic du DAG horaire
        start_date=DEBUT,
        catchup=False,
        max_active_runs=1,
        default_args=ARGUMENTS_PAR_DEFAUT,
        params=parametres(fenetre_h=24),
        tags=["smartgrid", "phase7", "ml"],
        doc_md=__doc__,
    ) as dag
):
    (
        tache("gold")
        >> tache("entrainement")
        >> tache("scoring")
        >> tache("collecte_metriques")
    )
