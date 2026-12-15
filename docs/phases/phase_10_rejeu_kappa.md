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
- [ ] `orchestration/dags/rejeu_kappa.py` (B)
- [ ] Indicateurs avant et après (comptages, sommes de contrôle Gold) (B)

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
| Gold après rejeu | indicateurs et sommes de contrôle Gold avant et après | identiques, ou expliqués par le correctif | à faire par B (DAG `rejeu_kappa`) |

## 6. Décisions et contrats produits
n/a Voir [decisions.md](../decisions.md).

Choix de conception :
- **Preuve sans risque d'abord** : par défaut le rejeu écrit dans des tables jetables et ne touche pas à la production. Il prouve que Bronze et Silver se reconstruisent depuis le journal seul.
- **Comparaison par somme de contrôle** : la somme des CRC32 des lignes ne dépend ni de l'ordre ni de la répartition ; les horodatages d'ingestion (`_ingest_ts`, `quarantaine_ts`) sont exclus.
- **Un correctif de règle se montre avec `--regle`** : le rejeu applique la règle modifiée, et les écarts sont expliqués au lieu d'être un échec.
- **Le droit à l'effacement s'applique aussi au rejeu** : le bac reprend la liste d'effacement de la production.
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
