# Phase 10 : Démonstration du rejeu Kappa

> Prérempli à partir de [phase_template.md](../phase_template.md) pendant la phase 0. Le responsable de la phase le complète et le tient à jour.

| Champ | Valeur |
|---|---|
| Responsable | A (Hamza) |
| Appui | B (Btissam) (indicateurs, DAG de rejeu) |
| Branche(s) | `feat/a-phase10-rejeu, feat/b-phase10-dag-rejeu` |
| Créneau prévu | S6 (17 déc.) (voir [planning.md](../planning.md)) |
| Statut | À faire |

## 1. Objectif
Montrer qu'en rejouant le journal Kafka on reconstruit Silver et Gold (par exemple après le correctif d'une règle).

## 2. Entrées et contrats consommés
| Contrat | Statut au démarrage | Remarque (mocks ?) |
|---|---|---|
| C-05 Jobs appelables | à vérifier au démarrage | job de rejeu |

## 3. Livrables
- [ ] `scripts/kappa_replay` (A)
- [ ] `orchestration/dags/rejeu_kappa.py` (B)
- [ ] Indicateurs avant et après (comptages, sommes de contrôle Gold) (B)

## 4. Comment lancer
Depuis un clone vierge :
```bash
# à préciser en phase 10
```

## 5. Tests
| Test | Commande | Résultat attendu | Résultat obtenu (date) |
|---|---|---|---|
| Reproductibilité | `indicateurs avant et après le rejeu` | identiques (ou différences expliquées par le correctif) |  |

## 6. Décisions et contrats produits
n/a Voir [decisions.md](../decisions.md).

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
