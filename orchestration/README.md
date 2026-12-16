# orchestration/ : DAG Airflow et supervision

**Propriétaire :** B (Btissam). Phase 7 : voir [docs/phases/phase_07_orchestration.md](../docs/phases/phase_07_orchestration.md). Phase 10 (DAG de rejeu) : voir [docs/phases/phase_10_rejeu_kappa.md](../docs/phases/phase_10_rejeu_kappa.md).

## Les DAG (Airflow 2.10.5 du Compose de A, compatibles 3.x)

| DAG | Planification | Tâches |
|---|---|---|
| `smartgrid_bout_en_bout` | toutes les heures | `bronze` → `ingestion_verifier` → `silver` → `qualite_silver` → `gold` → `scoring` → `collecte_metriques` |
| `smartgrid_entrainement` | chaque jour à 02:30 UTC | `gold` → `entrainement` → `scoring` → `collecte_metriques` |
| `rejeu_kappa` | manuel | `rejeu` → `gold` → `scoring` → `collecte_metriques` |

- Les quatre premières tâches du DAG horaire sont les **jobs de A** (contrat C-05), appelés par les commandes `SMARTGRID_CMD_*` du Compose. Il n'y a pas de mode simulé : sans commande, la tâche échoue.
- Silver tourne sans contrôle (`--sans-controle`) ; les contrôles Great Expectations sont la tâche suivante, et leur code 2 arrête le DAG avant la Gold.
- Chaque exécution retraite une fenêtre de `fenetre_h` heures (**49** par défaut, car un relevé peut arriver jusqu'à 48 h en retard, C-02) qui se termine à la fin de l'intervalle : les relevés en retard sont absorbés, et les écritures Delta (`replaceWhere`) rendent le retraitement **idempotent**.
- **Initialisation** : déclencher une fois `smartgrid_entrainement` avec `{"fenetre_h": 720}`. Cela construit 30 jours de Gold et un premier modèle `champion`, sans lequel le scoring horaire échoue.
- **Codes de retour** : `2` (contrôle qualité ou historique insuffisant) fait échouer la tâche **sans nouvelle tentative** ; `1` (erreur technique) déclenche jusqu'à **2 nouvelles tentatives**, espacées de 2 min.
- `catchup=False` et `max_active_runs=1` : pas de rattrapage automatique (c'est le rôle du rejeu Kappa), et jamais deux runs qui écrivent la même fenêtre.

## Code

| Fichier | Rôle |
|---|---|
| `dags/pipeline_bout_en_bout.py`, `dags/entrainement_modele.py`, `dags/rejeu_kappa.py` | Définition des DAG |
| `plugins/smartgrid/jobs.py` | Catalogue des jobs (C-05) et construction des commandes |
| `plugins/smartgrid/execution.py` | Lancement d'une commande, traduction des codes 0, 1 et 2 pour Airflow |
| `plugins/smartgrid/taches.py`, `dag_commun.py` | Fonction appelée par chaque tâche, réglages communs (retries, rappels) |
| `plugins/smartgrid/metriques.py` | Métriques C-06 au format Prometheus, envoi au Pushgateway, rappels d'état des tâches |
| `plugins/smartgrid/collecteur.py` | Fraîcheur des tables, dernier scoring, postes en surcharge prévue, qualité du modèle (test et production) |
| `docker/Dockerfile.tests` | Image de **test** avec Airflow 3.4 (pas le service du projet, qui est déclaré par A) |

## Configuration (variables d'environnement du conteneur Airflow, C-01)

| Variable | Défaut | Rôle |
|---|---|---|
| `SMARTGRID_EXEC_PREFIX` | vide | Préfixe des jobs Spark de B : `docker exec -w /work smartgrid-spark-1` dans le Compose |
| `SMARTGRID_CMD_<JOB>` | vide | Commande d'un job de A (`BRONZE`, `INGESTION_VERIFIER`, `SILVER`, `QUALITE_SILVER`, `REJEU`), déclarée par A ; `--date-debut` et `--date-fin` sont ajoutés |
| `SMARTGRID_CHEMIN_SILVER` | `s3a://lake/silver` | Silver de A, lue par la Gold |
| `SMARTGRID_CHEMIN_GOLD` | `s3a://lake/gold` | Gold et `ml_results` |
| `SMARTGRID_PUSHGATEWAY_URL` ou `PUSHGATEWAY_URL` | vide | Pushgateway Prometheus (`PUSHGATEWAY_URL` est déjà déclarée par A dans le service `spark`) ; vide : métriques seulement journalisées |
| `SMARTGRID_REPERTOIRE` | vide | Répertoire de travail des commandes |

## Tester

```bash
# Sans Airflow (Windows ou Linux) : commandes, codes de retour, métriques, collecteur Spark
pytest orchestration/tests

# Dans l'Airflow 2.10.5 du Compose : chargement des DAG
docker compose --profile base --profile lac --profile orchestration up -d
docker compose exec airflow airflow dags list-import-errors

# Un run réel, sans réactiver la planification horaire
docker compose exec airflow airflow dags test smartgrid_bout_en_bout 2026-11-30T00:00:00+00:00
```

L'essai de bout en bout (Airflow, conteneur Spark, Pushgateway) est décrit dans le document de phase.
