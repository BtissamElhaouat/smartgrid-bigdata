# Phase 12 : Rapport, soutenance et fiches de contribution

> Prérempli à partir de [phase_template.md](../phase_template.md) pendant la phase 0. Le responsable de la phase le complète et le tient à jour.

| Champ | Valeur |
|---|---|
| Responsable | Tous |
| Appui | Relecture croisée |
| Branche(s) | `feat/a-phase12-rapport, feat/b-phase12-rapport` |
| Créneau prévu | S7 (18 déc.) (voir [planning.md](../planning.md)) |
| Statut | À faire |

## 1. Objectif
Rédiger le rapport, les diapositives (10 à 15) et les fiches de contribution individuelles (tirées de git log).

## 2. Entrées et contrats consommés
| Contrat | Statut au démarrage | Remarque (mocks ?) |
|---|---|---|
| n/a | à vérifier au démarrage |  |

## 3. Livrables
- [ ] Rapport : problématique et architecture (pilote A, relecture B) ; ingestion, lakehouse, qualité (A) ; **analytics, cube, ML, MLOps (B)** ; **orchestration, restitution, gouvernance, RGPD (B, monitoring : A)**
- [ ] Diapositives : chacun les siennes, relues par l'autre
- [ ] Fiche de contribution individuelle : `git log --author=...`

## 4. Comment lancer
Depuis un clone vierge :
```bash
git shortlog -sn --all
git log --author="<nom>" --stat
```

## 5. Tests
| Test | Commande | Résultat attendu | Résultat obtenu (date) |
|---|---|---|---|
| Répétition chronométrée | `répétition à deux` | ≤ durée imposée |  |

## 6. Décisions et contrats produits
n/a Voir [decisions.md](../decisions.md).

## 7. Ce que chacun doit savoir expliquer à l'oral
**Le responsable :**
- Chacun : ses composants, sans lire les diapositives

**L'autre membre (niveau « comprendre et résumer ») :**
- Chacun : résumer la partie de l'autre (répétition croisée)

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
