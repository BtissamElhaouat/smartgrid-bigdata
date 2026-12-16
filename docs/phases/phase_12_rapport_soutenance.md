# Phase 12 : Rapport, soutenance et fiches de contribution

| Champ | Valeur |
|---|---|
| Responsable | Tous |
| Appui | Relecture croisée |
| Branche(s) | `feat/a-phase12-rapport, feat/b-phase12-rapport` |
| Créneau prévu | S7 (18 déc.) (voir [planning.md](../planning.md)) |
| Statut | En cours : parties de B rédigées (16/12) ; reste l'assemblage avec A, les captures Power BI et la répétition |

## 1. Objectif
Rédiger le rapport, les diapositives (10 à 15) et les fiches de contribution individuelles (tirées de git log).

## 2. Entrées et contrats consommés
| Contrat | Statut au démarrage | Remarque (mocks ?) |
|---|---|---|
| n/a | à vérifier au démarrage |  |

## 3. Livrables
- [ ] Rapport : problématique et architecture (pilote A, relecture B) ; ingestion, lakehouse, qualité (A) ; **analytics, cube, ML, MLOps (B) : rédigé** ; **orchestration, restitution, gouvernance, RGPD (B, monitoring : A) : rédigé**, captures Power BI à ajouter
- [ ] Diapositives : chacun les siennes, relues par l'autre. A : terminées ; B : 8 diapositives terminées (16/12), à relire par A
- [x] Fiche de contribution de B : 37 commits, 13 PR (16/12)
- [ ] Fiche de contribution de A

Le rapport, les diapositives et les fiches sont hors du dépôt (dossier `rapport/`, non versionné) : ce sont des livrables de rendu, pas du code. Chiffres repris des documents de phase, tous mesurés sur les vraies données.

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
| Chiffres du rapport de B | comparés aux documents des phases 5 à 9 | identiques | OK (16/12) |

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
| 16/12 | B : parties du rapport, 8 diapositives et fiche de contribution rédigées ; démo d'effacement devant le jury avec **CLI-000002** (CLI-000001 est déjà effacé) |
