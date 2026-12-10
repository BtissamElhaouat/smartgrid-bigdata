# Phase 11 : Tests, démo de bout en bout et README

> Prérempli à partir de [phase_template.md](../phase_template.md) pendant la phase 0. Le responsable de la phase le complète et le tient à jour.

| Champ | Valeur |
|---|---|
| Responsable | Tous |
| Appui | Tests : chacun les siens ; démo et README : A |
| Branche(s) | `feat/a-phase11-e2e, feat/b-phase11-tests` |
| Créneau prévu | S6 (17 déc.) (voir [planning.md](../planning.md)) |
| Statut | À faire |

## 1. Objectif
Fiabiliser la démo : tests de chaque périmètre, script de bout en bout, démo répétée depuis un clone vierge.

## 2. Entrées et contrats consommés
| Contrat | Statut au démarrage | Remarque (mocks ?) |
|---|---|---|
| Tous | à vérifier au démarrage |  |

## 3. Livrables
- [ ] `scripts/e2e.sh`, script de démo (A)
- [ ] Tests B : `analytics/tests`, `ml/tests`, `orchestration/tests`, `governance/` (vérification de l'effacement)
- [ ] README final (A)

## 4. Comment lancer
Depuis un clone vierge :
```bash
./scripts/e2e.sh   # à définir par A
```

## 5. Tests
| Test | Commande | Résultat attendu | Résultat obtenu (date) |
|---|---|---|---|
| E2E depuis un clone vierge | `scripts/e2e.sh` | succès |  |

## 6. Décisions et contrats produits
n/a Voir [decisions.md](../decisions.md).

## 7. Ce que chacun doit savoir expliquer à l'oral
**Le responsable :**
- Chacun : la stratégie de test de son périmètre

**L'autre membre (niveau « comprendre et résumer ») :**
- Déroulé de la démo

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
