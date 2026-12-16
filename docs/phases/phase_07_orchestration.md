# Phase 7 : Orchestration Airflow et supervision

| Champ | Valeur |
|---|---|
| Responsable | B (Btissam) |
| Appui | A (Hamza) |
| Branche(s) | `feat/b-phase7-orchestration` |
| Créneau prévu | S4 (14–15 déc.) (voir [planning.md](../planning.md)) |
| Statut | **Terminé, en relecture** (run réel de bout en bout le 16/12) |

## 1. Objectif
DAG Airflow de bout en bout (ingestion → qualité → Silver → Gold → scoring → métriques), DAG d'entraînement, DAG de rejeu Kappa, et publication des métriques de supervision (C-06).

## 2. Entrées et contrats consommés
| Contrat | Statut au démarrage | Remarque |
|---|---|---|
| C-01 Services Docker | Figé | Airflow 2.10.5, Spark, Pushgateway, statsd-exporter (image `smartgrid-airflow:2.10.5` de A) |
| C-05 Jobs appelables | Rempli par A (PR #13) | Commandes `SMARTGRID_CMD_*` dans le Compose ; aucune donnée simulée |
| C-06 Métriques | Proposé par B | Implémenté ; consommé par le Grafana et les alertes de A (`monitoring/`) |

## 3. Livrables
- [x] `orchestration/dags/pipeline_bout_en_bout.py` : horaire, `bronze` → `ingestion_verifier` → `silver` → `qualite_silver` → `gold` → `scoring` → `collecte_metriques`
- [x] `orchestration/dags/entrainement_modele.py` : quotidien, `gold` → `entrainement` → `scoring` → `collecte_metriques`
- [x] `orchestration/dags/rejeu_kappa.py` : manuel, `rejeu` → `gold` → `scoring` → `collecte_metriques` (fenêtre de 720 h par défaut)
- [x] `orchestration/plugins/smartgrid/` : catalogue des jobs (C-05), exécution et codes de retour, métriques C-06, collecteur
- [x] `orchestration/tests/` : commandes, codes de retour, métriques, collecteur Spark, chargement et structure des DAG
- [x] C-05 et C-06 consignés dans [decisions.md](../decisions.md)

Le dossier prévu `plugins/supervision/` s'appelle finalement `plugins/smartgrid/` : un seul paquet pour les jobs et la supervision.

## 4. Comment lancer
Depuis un clone vierge, avec les images de A chargées (`docker load -i smartgrid-images.tar.gz`) et les données des phases 2 à 6 en place :
```bash
python infra/preparer_env.py                     # crée .env (ajouter DOCKER_GID=0 sous Docker Desktop)
docker compose --profile base --profile lac --profile ml --profile orchestration --profile supervision up -d
docker compose exec airflow airflow dags list-import-errors      # attendu : aucune erreur

# Initialisation (une fois) : 30 jours de Gold et un premier modèle champion
docker compose exec airflow airflow dags test smartgrid_entrainement 2026-11-30T02:30:00+00:00
# Un run horaire réel, sans réactiver la planification
docker compose exec airflow airflow dags test smartgrid_bout_en_bout 2026-11-30T01:00:00+00:00
```
Interface Airflow : http://127.0.0.1:8080. Pushgateway : http://127.0.0.1:9091. Grafana : tableau « Supervision » de A.

## 5. Tests
| Test | Commande | Résultat attendu | Résultat obtenu (date) |
|---|---|---|---|
| Tests unitaires (Windows, sans Airflow) | `pytest orchestration/tests` | tout passe | **38 réussis, 1 ignoré** (le chargement des DAG demande Airflow) ; ruff OK (16/12) |
| Tests dans le vrai Airflow 2.10.5 | tests et DAG copiés dans le conteneur `airflow`, puis `pytest` | tout passe | **41 réussis, 1 ignoré** (16/12) |
| Chargement des DAG | `airflow dags list-import-errors` | aucune erreur, 3 DAG | aucune erreur ; `smartgrid_bout_en_bout`, `smartgrid_entrainement`, `rejeu_kappa` chargés (16/12) |
| Run réel de bout en bout | `airflow dags test smartgrid_bout_en_bout 2026-11-30T01:00:00+00:00` | 7 tâches en succès | **7/7 en succès en 18 min 56 s** sur la fenêtre [28/11 00:00, 30/11 01:00[ (16/12), détail ci-dessous |
| Métriques métier | `curl 127.0.0.1:9091/metrics` | métriques `smartgrid_*` présentes | présentes : MAE test 1,13 kW, MAE production 1,19 kW (version 2), 3 postes en surcharge prévue sur 24 h (16/12) |
| Métriques d'état des tâches | idem, `smartgrid_job_last_status` | présente | absente pendant le run (variable manquante dans le service `airflow`, voir § 6) ; envoi vérifié à la main depuis le conteneur Airflow avec `PUSHGATEWAY_URL` posée (16/12) |

Détail du run réel (données réelles du générateur, 400 compteurs, 20 postes) :

| Tâche | Job | Durée | Code |
|---|---|---|---|
| `bronze` | A | 17 s | 0 |
| `ingestion_verifier` | A | 2 min 27 | 0 |
| `silver` | A | 8 min 08 | 0 |
| `qualite_silver` | A (Great Expectations) | 2 min 27 | 0 |
| `gold` | B | 2 min 59 | 0 |
| `scoring` | B | 1 min 28 | 0 |
| `collecte_metriques` | B | 1 min 08 | 0 |

## 6. Décisions et contrats produits
- **C-05** : les commandes de A sont lancées par `docker exec -w /work smartgrid-spark-1` (socket Docker monté dans Airflow, compromis accepté par A pour une démo locale). Silver tourne avec `--sans-controle` et les contrôles sont une tâche à part, pour qu'un code 2 arrête le DAG avant la Gold sans nouvelle tentative.
- **Fenêtre de 49 h** : chaque run retraite les 49 dernières heures (retards jusqu'à 48 h, C-02). Les écritures `replaceWhere` rendent le retraitement idempotent.
- **Pas de mode simulé** : un job de A sans commande fait échouer la tâche.
- **Date de début des DAG au 01/10/2026**, avant les données du générateur : sinon `airflow dags test` sur l'historique ne crée aucune tâche. Sans effet sur la planification (`catchup=False`).
- **C-06** : métriques implémentées dans `plugins/smartgrid/metriques.py` et `collecteur.py`. La table `gold_ops_supervision` prévue au brouillon n'est pas faite : Prometheus garde déjà l'historique.
- **Proposition à A** (fichier `docker-compose.yml`, service `airflow`) : ajouter `PUSHGATEWAY_URL: http://pushgateway:9091` aux variables d'environnement, comme pour le service `spark`. Raison : les rappels de tâches d'Airflow poussent `smartgrid_job_last_status`, `smartgrid_job_duration_seconds` et `smartgrid_job_last_success_timestamp_seconds`, attendues par l'alerte « job en échec » de A. En attendant, l'état des tâches reste visible par les métriques StatsD natives d'Airflow.

## 7. Ce que chacun doit savoir expliquer à l'oral
**Le responsable :**
- Structure du DAG, dépendances, nouvelles tentatives (code 1 : 2 essais à 2 min ; code 2 : aucun), idempotence par fenêtre réécrite
- Pourquoi `catchup=False` et `max_active_runs=1` : l'historique se retraite par le rejeu Kappa, jamais deux runs sur la même fenêtre
- Appel des jobs Spark par `docker exec` (au lieu de l'API Fabric) et le compromis du socket Docker
- Métriques de fraîcheur, de scoring et de qualité du modèle (test contre production)

**L'autre membre (niveau « comprendre et résumer ») :**
- L'ordre des étapes ; un contrôle qualité en échec arrête le DAG avant la Gold

## 8. Définition de « terminé »
- [x] La phase tourne (commandes de la section 4, run réel du 16/12)
- [x] Les tests de la section 5 passent, et leur résultat est consigné
- [x] Le présent document est à jour
- [x] Les contrats sont consignés dans `docs/decisions.md`
- [ ] La PR est relue et approuvée par l'autre membre
- [ ] La phase est validée par le binôme en réunion (date : )

## 9. Journal
| Date | Événement, problème ou décision |
|---|---|
| 15/12 | DAG écrits et testés dans une image Airflow 3.4 de test ; proposition C-05 (socket Docker) acceptée par A |
| 16/12 | Images de A chargées ; DAG branchés sur les commandes réelles de A, mode simulé retiré, fenêtre de 49 h, DAG `rejeu_kappa` ajouté |
| 16/12 | Premier `dags test` sans tâche (date de début après la date logique) : début reculé au 01/10 |
| 16/12 | Run réel : 7/7 en succès en 18 min 56 s ; métriques métier dans le Pushgateway ; `PUSHGATEWAY_URL` manquante dans le service `airflow` (proposition à A) |
