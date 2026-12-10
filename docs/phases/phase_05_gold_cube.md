# Phase 5 : Gold et cube analytique Spark SQL

> Prérempli à partir de [phase_template.md](../phase_template.md) pendant la phase 0. Le responsable de la phase le complète et le tient à jour.

| Champ | Valeur |
|---|---|
| Responsable | B (Btissam) |
| Appui | A (Hamza) |
| Branche(s) | `feat/b-phase5-gold-cube` |
| Créneau prévu | S2–S3 (12–13 déc.) (voir [planning.md](../planning.md)) |
| Statut | À faire |

## 1. Objectif
Construire les tables `gold_*` et le cube Spark SQL poste × secteur × tranche horaire × type de client, d'abord sur des mocks conformes aux contrats, puis sur Silver.

## 2. Entrées et contrats consommés
| Contrat | Statut au démarrage | Remarque (mocks ?) |
|---|---|---|
| C-02 Événements | à vérifier au démarrage | mocks si non figé |
| C-03 Postgres CDC | à vérifier au démarrage | mocks si non figé |
| C-04 Silver | à vérifier au démarrage | mocks jusqu'au 13 déc. |

## 3. Livrables
- [ ] `analytics/mocks/` (données de test conformes aux contrats)
- [ ] `analytics/gold/` : `gold_dim_*`, `gold_fact_*`, `gold_profil_conso_client`
- [ ] `analytics/cube/` : `gold_cube_charge` et requêtes types
- [ ] `analytics/tests/`
- [ ] P-01 validé avec A

## 4. Comment lancer
Depuis un clone vierge :
```bash
# à préciser en phase 5
python -m analytics.gold.build --source mock|silver --date-debut ... --date-fin ...
```

## 5. Tests
| Test | Commande | Résultat attendu | Résultat obtenu (date) |
|---|---|---|---|
| Conservation de l'énergie | `pytest analytics/tests` | Σ énergie Gold = Σ énergie Silver |  |
| Charge poste | `pytest` | max de la somme synchrone (pas la somme des max) |  |
| Cube | `pytest` | le total général est égal au total des faits |  |

## 6. Décisions et contrats produits
P-01 (schéma Gold, seuils, tranches horaires). Voir [decisions.md](../decisions.md).

## 7. Ce que chacun doit savoir expliquer à l'oral
**Le responsable :**
- Modèle en étoile et grain de chaque table
- Mesures additives, semi-additives et non additives (taux de charge)
- `CUBE`, `GROUPING SETS` et `grouping_id()` en Spark SQL
- Pourquoi la charge du poste est la somme synchrone

**L'autre membre (niveau « comprendre et résumer ») :**
- Ce que contient le cube et à quelle question il répond
- La définition d'une surcharge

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
