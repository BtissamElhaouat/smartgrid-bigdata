# Phase 10 : Démonstration du rejeu Kappa

> Prérempli à partir de [phase_template.md](../phase_template.md) pendant la phase 0. Le responsable de la phase le complète et le tient à jour.

| Champ | Valeur |
|---|---|
| Responsable | A (Hamza) |
| Appui | B (Btissam) (indicateurs, DAG de rejeu) |
| Branche(s) | `feat/a-phase10-rejeu, feat/b-phase10-dag-rejeu` |
| Créneau prévu | S6 (17 déc.) (voir [planning.md](../planning.md)) |
| Statut | En relecture (partie A) |

## 1. Objectif
Montrer qu'en rejouant le journal Kafka on reconstruit Silver et Gold (par exemple après le correctif d'une règle).

## 2. Entrées et contrats consommés
| Contrat | Statut au démarrage | Remarque (mocks ?) |
|---|---|---|
| C-05 Jobs appelables | à vérifier au démarrage | job de rejeu |

## 3. Livrables
- [x] `scripts/kappa_replay.py` (A) : rejeu de Kafka vers Bronze puis Silver, avec comparaison avant et après
- [x] Variable `SMARTGRID_CMD_REJEU` pour le DAG de B (C-05)
- [x] `orchestration/dags/rejeu_kappa.py` (B, PR #25) : rejeu → gold → scoring → collecte_metriques
- [x] Indicateurs avant et après (comptages, sommes de contrôle Gold) (B) : `analytics/indicateurs.py`

## 4. Comment lancer
Depuis un clone vierge :
Pile `base` et `lac` démarrée, Bronze et Silver déjà remplis :
```powershell
# Essai sans risque : rejoue Kafka depuis le début dans des tables jetables et compare
docker compose --profile lac exec spark python -m scripts.kappa_replay --date-debut "2026-11-30 00:00:00" --date-fin "2026-12-01 00:00:00"
# Effet d'un correctif de règle (ici : trous imputés jusqu'à 8 pas, pics tolérés)
docker compose --profile lac exec spark python -m scripts.kappa_replay --regle PAS_IMPUTABLES_MAX=8 --regle TOLERANCE_RELATIVE=5
# Reconstruction des vraies tables (à lancer après un correctif ; ensuite, DAG rejeu_kappa de B pour la Gold)
docker compose --profile lac exec spark python -m scripts.kappa_replay --cible production
```
Les comparaisons sont aussi écrites en JSON dans `data/rejeu/`. Codes de retour : 0 identique (ou écarts attendus car une règle a changé), 1 erreur technique, 2 différences sans correctif.

## 5. Tests
| Test | Commande | Résultat attendu | Résultat obtenu (date) |
|---|---|---|---|
| Reproductibilité (bac) | rejeu complet de Kafka dans `s3a://lake/rejeu/` puis comparaison, sur le 30/11 | Bronze et Silver identiques | OK : 6 tables Bronze (40 669 relevés, 1 245 événements CDC) et 5 tables Silver identiques (lignes et sommes de contrôle), mêmes 306 rejets et 418 relevés imputés (15/12) |
| Effet d'un correctif | `--regle PAS_IMPUTABLES_MAX=8 --regle TOLERANCE_RELATIVE=5` | seules les tables concernées changent | OK : 4 écarts, tous attendus : 37 pics ne sont plus rejetés (306 à 269 rejets), 381 relevés imputés au lieu de 418 ; Bronze et référentiel inchangés (15/12) |
| Reconstruction en production | `--cible production` | tables identiques après relecture de Kafka | OK : identiques, aucun doublon en Bronze (15/12) |
| Tests | `docker compose --profile lac exec spark python -m pytest lakehouse/tests/test_rejeu.py` | tout réussi | 5 réussis (15/12) |
| DAG de rejeu (B) | `airflow dags test rejeu_kappa 2026-11-30T01:00:00+00:00 -c '{"fenetre_h": 49}'` | 4 tâches en succès | **OK en 31 min 26 s** (16/12) : rejeu 25 min (Bronze relu depuis le début de Kafka, 1 107 486 relevés ; Silver sur 49 h, 78 204 relevés et 626 en quarantaine, toutes tables identiques), gold 3 min 16, scoring 1 min 34, métriques 1 min 16 |
| Gold après rejeu (B) | `python -m analytics.indicateurs --instant "2026-12-16 21:28:00" --sortie data/rejeu/gold_avant.json`, puis `python -m analytics.indicateurs --sortie data/rejeu/gold_apres.json --comparer-a data/rejeu/gold_avant.json` | identiques, ou expliqués par le correctif | **OK, code 0** (16/12) : les 7 tables Gold et `ml_results` sont identiques (lignes, sommes de contrôle, énergie 574 159,1 kWh) entre la version écrite par le DAG horaire (21:05) et celle écrite par le rejeu (21:55) |
| Tests des indicateurs (B) | `pytest analytics/tests/test_indicateurs.py` | tout réussi | 5 réussis (16/12) |

## 6. Décisions et contrats produits
n/a Voir [decisions.md](../decisions.md).

Choix de conception :
- **Preuve sans risque d'abord** : par défaut le rejeu écrit dans des tables jetables et ne touche pas à la production. Il prouve que Bronze et Silver se reconstruisent depuis le journal seul.
- **Comparaison par somme de contrôle** : la somme des CRC32 des lignes ne dépend ni de l'ordre ni de la répartition ; les horodatages d'ingestion (`_ingest_ts`, `quarantaine_ts`) sont exclus.
- **Un correctif de règle se montre avec `--regle`** : le rejeu applique la règle modifiée, et les écarts sont expliqués au lieu d'être un échec.
- **Le droit à l'effacement s'applique aussi au rejeu** : le bac reprend la liste d'effacement de la production.
- **Contrôle de la Gold (B)** : même somme de contrôle que pour Bronze et Silver (somme des CRC32), mais les flottants sont arrondis à 6 décimales. Une somme en double dépend de l'ordre des additions, qui change d'un calcul Spark à l'autre : sans arrondi, les 5 tables portant de l'énergie différaient alors que l'énergie ne changeait que de 0,001 kWh sur 574 159. L'état « avant » se relit après coup par time travel Delta (`--instant`).
- **Ce que le rejeu ne couvre pas** : le topic `releve` ne peut pas être modifié, donc un relevé effacé revient dans Bronze (et reste écarté de Silver) ; les données personnelles de Bronze sont à effacer par le script de B.

## 7. Ce que chacun doit savoir expliquer à l'oral
**Le responsable :**
- A : offsets, rétention, idempotence des écritures
- B : DAG de rejeu et indicateurs de contrôle

**L'autre membre (niveau « comprendre et résumer ») :**
- Pourquoi le rejeu remplace la couche batch de Lambda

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
| 16/12 | B : DAG `rejeu_kappa` lancé sur la fenêtre du dernier run horaire ; Bronze, Silver et Gold identiques après rejeu. Premier essai de comparaison Gold en échec à cause du bruit d'arrondi des sommes en double : flottants arrondis à 6 décimales dans la somme de contrôle |
