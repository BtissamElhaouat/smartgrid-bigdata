# Phase 7 : Orchestration Airflow et supervision

> Prérempli à partir de [phase_template.md](../phase_template.md) pendant la phase 0. Le responsable de la phase le complète et le tient à jour.

| Champ | Valeur |
|---|---|
| Responsable | B (Btissam) |
| Appui | A (Hamza) |
| Branche(s) | `feat/b-phase7-orchestration` |
| Créneau prévu | S4 (14–15 déc.) (voir [planning.md](../planning.md)) |
| Statut | À faire |

## 1. Objectif
DAG Airflow de bout en bout (ingestion → qualité → Silver → Gold → features → scoring → contrôles de fraîcheur) et publication des métriques de supervision.

## 2. Entrées et contrats consommés
| Contrat | Statut au démarrage | Remarque (mocks ?) |
|---|---|---|
| C-01 Services Docker | à vérifier au démarrage |  |
| C-05 Jobs appelables | à vérifier au démarrage |  |
| C-06 Métriques | à vérifier au démarrage | B fournit |

## 3. Livrables
- [ ] `orchestration/dags/pipeline_bout_en_bout.py`
- [ ] `orchestration/plugins/supervision/` (métriques C-06)
- [ ] `orchestration/tests/` (import des DAG, structure)
- [ ] C-05 et C-06 figés

## 4. Comment lancer
Depuis un clone vierge :
```bash
docker compose --profile orchestration up -d   # profil à confirmer (C-01)
# UI Airflow : http://localhost:<port>
```

## 5. Tests
| Test | Commande | Résultat attendu | Résultat obtenu (date) |
|---|---|---|---|
| Import des DAG | `pytest orchestration/tests` | aucune erreur d'import, pas de cycle |  |
| Exécution | `déclenchement manuel` | toutes les tâches en succès ; métriques visibles dans Prometheus |  |

## 6. Décisions et contrats produits
C-05, C-06. Voir [decisions.md](../decisions.md).

## 7. Ce que chacun doit savoir expliquer à l'oral
**Le responsable :**
- Structure du DAG, dépendances, retries, idempotence
- Appel des jobs Fabric depuis Airflow
- Métriques de fraîcheur et d'état

**L'autre membre (niveau « comprendre et résumer ») :**
- L'ordre des étapes et ce qui se passe en cas d'échec

## 8. Définition de « terminé »
- [ ] La phase tourne depuis un clone vierge (commandes de la section 4)
- [ ] Les tests de la section 5 passent, et leur résultat est consigné
- [ ] Le présent document est à jour
- [ ] Les contrats sont consignés dans `docs/decisions.md`
- [ ] La PR est relue et approuvée par l'autre membre
- [ ] La phase est validée par le binôme en réunion (date : )

## 9. Journal
| Date | Événement, problème ou décision |
|---|---|
