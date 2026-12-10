# Phase 9 : Gouvernance, sécurité et RGPD

> Prérempli à partir de [phase_template.md](../phase_template.md) pendant la phase 0. Le responsable de la phase le complète et le tient à jour.

| Champ | Valeur |
|---|---|
| Responsable | B (Btissam) |
| Appui | A (Hamza) (DELETE et VACUUM Delta) |
| Branche(s) | `feat/b-phase9-gouvernance` |
| Créneau prévu | S5 (16 déc.) (voir [planning.md](../planning.md)) |
| Statut | À faire |

## 1. Objectif
Catalogue de métadonnées (simplifié si l'encadrant l'accepte), matrice des rôles et des accès, registre RGPD des traitements, démo d'effacement d'un client (profils de consommation).

## 2. Entrées et contrats consommés
| Contrat | Statut au démarrage | Remarque (mocks ?) |
|---|---|---|
| C-03 Postgres CDC | à vérifier au démarrage | champs personnels |
| C-04 Silver | à vérifier au démarrage | colonnes pseudonymisées |

## 3. Livrables
- [ ] `governance/catalogue/`
- [ ] `governance/roles/` (matrice rôles × données × droits ; rôles du workspace Fabric)
- [ ] `governance/rgpd/registre.md`
- [ ] `governance/rgpd/procedure_effacement.md` et script de vérification

## 4. Comment lancer
Depuis un clone vierge :
```bash
# à préciser en phase 9
```

## 5. Tests
| Test | Commande | Résultat attendu | Résultat obtenu (date) |
|---|---|---|---|
| Effacement | `requête de contrôle après DELETE et VACUUM` | aucune ligne du client, y compris par time travel |  |

## 6. Décisions et contrats produits
Niveau de catalogue retenu (encadrant). Voir [decisions.md](../decisions.md).

## 7. Ce que chacun doit savoir expliquer à l'oral
**Le responsable :**
- Bases légales, finalités, durées de conservation
- Pseudonymisation et anonymisation
- Droit à l'effacement avec Delta : DELETE, puis VACUUM et time travel
- Principe du moindre privilège

**L'autre membre (niveau « comprendre et résumer ») :**
- A : DELETE et VACUUM Delta en pratique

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
