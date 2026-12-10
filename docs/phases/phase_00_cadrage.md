# Phase 0 : Cadrage

> Prérempli à partir de [phase_template.md](../phase_template.md) pendant la phase 0. Le responsable de la phase le complète et le tient à jour.

| Champ | Valeur |
|---|---|
| Responsable | Tous (B (Btissam) pilote) |
| Appui | A (Hamza) |
| Branche(s) | `feat/b-phase0-cadrage` |
| Créneau prévu | S1 (10 déc.) (voir [planning.md](../planning.md)) |
| Statut | En relecture |

## 1. Objectif
Poser le cadre commun : fiche de proposition, CLAUDE.md (conventions et protocole de phase), registre des décisions et contrats, modèles de documents, planning et risques.

## 2. Entrées et contrats consommés
| Contrat | Statut au démarrage | Remarque (mocks ?) |
|---|---|---|
| n/a | n/a | La phase 0 produit les modèles de contrats. |

## 3. Livrables
- [ ] `CLAUDE.md`
- [ ] `docs/fiche_proposition.md`
- [ ] `docs/decisions.md` (modèle, contrats C-01 à C-06, brouillons P-01 et P-02)
- [ ] `docs/phase_template.md` et `docs/phases/phase_00` à `phase_12`
- [ ] `docs/planning.md`, `docs/risques.md`
- [ ] `analytics/`, `ml/`, `orchestration/`, `governance/` avec leur README
- [ ] `.gitignore`

## 4. Comment lancer
Depuis un clone vierge :
```bash
# Pas de code exécutable dans cette phase.
git clone <url> && cd <depot>
git switch feat/b-phase0-cadrage
```

## 5. Tests
| Test | Commande | Résultat attendu | Résultat obtenu (date) |
|---|---|---|---|
| Liens internes des documents valides | relecture | aucun lien cassé |  |
| Aucun secret commité | `git log -p \| grep -i -e password -e secret -e token` | aucun résultat |  |

## 6. Décisions et contrats produits
D-001 à D-006 (proposées), C-01 à C-06 (créés), P-01 et P-02 (brouillons). Voir [decisions.md](../decisions.md).

## 7. Ce que chacun doit savoir expliquer à l'oral
**Le responsable :**
- Pourquoi Kappa plutôt que Lambda, et la limite du rejeu
- Le rôle de chaque couche du médaillon
- Les contrats d'interface et pourquoi on les fige avant de développer
- Le protocole de phase et la définition de « terminé »

**L'autre membre (niveau « comprendre et résumer ») :**
- La même chose : la phase 0 est commune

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
| 2026-12-10 | Création du dépôt, de la branche `feat/b-phase0-cadrage` et des documents de cadrage. Rendu fixé au 20 déc. : planning compressé à 11 jours. Fabric pas encore testé. |
