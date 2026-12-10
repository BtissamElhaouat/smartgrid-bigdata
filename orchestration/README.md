# orchestration/ : DAG Airflow et supervision

**Propriétaire :** B (Btissam). Phase 7 : voir [docs/phases/phase_07_orchestration.md](../docs/phases/phase_07_orchestration.md). Phase 10 (DAG de rejeu, à venir) : voir [docs/phases/phase_10_rejeu_kappa.md](../docs/phases/phase_10_rejeu_kappa.md).

## Les DAG (Airflow 3.x, compatibles 2.10+)

| DAG | Planification | Tâches |
|---|---|---|
| `smartgrid_bout_en_bout` | toutes les heures | `ingestion_verifier` → `bronze` → `qualite_silver` → `silver` → `gold` → `scoring` → `collecte_metriques` |
| `smartgrid_entrainement` | chaque jour à 02:30 UTC | `gold` → `entrainement` → `scoring` → `collecte_metriques` |

- Les quatre premières tâches du DAG horaire sont les **jobs de A** (contrat C-05). Tant que C-05 n'est pas figé, elles sont **simulées** en mode `mock`.
- Chaque exécution retraite une fenêtre de `fenetre_h` heures (3 par défaut) qui se termine à la fin de l'intervalle : les relevés en retard sont absorbés, et les écritures Delta (`replaceWhere`) rendent le retraitement **idempotent**.
- **Initialisation** : déclencher une fois `smartgrid_entrainement` avec `{"fenetre_h": 720}`. Cela construit 30 jours de Gold et un premier modèle `champion`, sans lequel le scoring horaire échoue.
- **Codes de retour** : `2` (contrôle qualité ou historique insuffisant) fait échouer la tâche **sans nouvelle tentative** ; `1` (erreur technique) déclenche jusqu'à **2 nouvelles tentatives**, espacées de 2 min.
- `catchup=False` et `max_active_runs=1` : pas de rattrapage automatique (c'est le rôle du rejeu Kappa), et jamais deux runs qui écrivent la même fenêtre.

## Code

| Fichier | Rôle |
|---|---|
| `dags/pipeline_bout_en_bout.py`, `dags/entrainement_modele.py` | Définition des DAG |
| `plugins/smartgrid/jobs.py` | Catalogue des jobs (C-05) et construction des commandes |
| `plugins/smartgrid/execution.py` | Lancement d'une commande, traduction des codes 0, 1 et 2 pour Airflow |
| `plugins/smartgrid/taches.py`, `dag_commun.py` | Fonction appelée par chaque tâche, réglages communs (retries, rappels) |
| `plugins/smartgrid/metriques.py` | Métriques C-06 au format Prometheus, envoi au Pushgateway, rappels d'état des tâches |
| `plugins/smartgrid/collecteur.py` | Fraîcheur des tables, dernier scoring, postes en surcharge prévue, qualité du modèle (test et production) |
| `docker/Dockerfile.tests` | Image de **test** avec Airflow 3.4 (pas le service du projet, qui est déclaré par A) |

## Configuration (variables d'environnement du conteneur Airflow, C-01)

| Variable | Défaut | Rôle |
|---|---|---|
| `SMARTGRID_MODE` | `mock` | `mock` : jobs de A simulés, Gold sur données simulées ; `reel` : vraies données |
| `SMARTGRID_EXEC_PREFIX` | vide | Préfixe des jobs Spark, par exemple `docker exec -w /work smartgrid-spark` |
| `SMARTGRID_CHEMIN_DELTA` | `/work/data/delta` | Racine des tables Delta |
| `SMARTGRID_CMD_<JOB>` | vide | Commande d'un job de A (`BRONZE`, `SILVER`, `QUALITE_SILVER`, `INGESTION_VERIFIER`) ; les arguments `--date-debut` et `--date-fin` sont ajoutés |
| `SMARTGRID_PUSHGATEWAY_URL` | vide | Pushgateway Prometheus ; vide : métriques seulement journalisées |
| `SMARTGRID_REPERTOIRE` | vide | Répertoire de travail des commandes |

## Tester

```bash
# Sans Airflow (Windows ou Linux) : commandes, codes de retour, métriques, collecteur Spark
pytest orchestration/tests

# Avec un vrai Airflow 3.4 : chargement des DAG
docker build -t smartgrid-b-airflow-tests -f orchestration/docker/Dockerfile.tests orchestration
MSYS_NO_PATHCONV=1 docker run --rm -v "C:/<dépôt>:/work" smartgrid-b-airflow-tests
```

L'essai de bout en bout (Airflow, conteneur Spark, Pushgateway) est décrit dans le document de phase.
