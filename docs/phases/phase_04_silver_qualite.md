# Phase 4 : Silver et qualité

> Prérempli à partir de [phase_template.md](../phase_template.md) pendant la phase 0. Le responsable de la phase le complète et le tient à jour.

| Champ | Valeur |
|---|---|
| Responsable | A (Hamza) |
| Appui | B (Btissam) |
| Branche(s) | `feat/a-phase4-silver` |
| Créneau prévu | S3 (13 déc.) (voir [planning.md](../planning.md)) |
| Statut | À faire |

## 1. Objectif
Produire des tables `silver_*` fiables : traitement des manquants, doublons, index négatifs et relevés en retard ; contrôles Great Expectations ; quarantaine ; pseudonymisation des clients.

## 2. Entrées et contrats consommés
| Contrat | Statut au démarrage | Remarque (mocks ?) |
|---|---|---|
| C-02 Événements | à vérifier au démarrage |  |
| C-03 Postgres CDC | à vérifier au démarrage |  |

## 3. Livrables
- [ ] Tables `silver_*` et `silver_quarantaine_*`
- [ ] Suites Great Expectations et Data Docs
- [ ] Pseudonymisation (`client_pseudo_id`)
- [ ] Contrat **C-04** figé

## 4. Comment lancer
Depuis un clone vierge :
```bash
# à définir par A
```

## 5. Tests
| Test | Commande | Résultat attendu | Résultat obtenu (date) |
|---|---|---|---|
| Suites GE | `exécution des checkpoints` | succès ; anomalies en quarantaine |  |
| Pseudonymisation | `recherche d'identifiants directs en Silver` | aucun |  |

## 6. Décisions et contrats produits
C-04. Voir [decisions.md](../decisions.md).

## 7. Ce que chacun doit savoir expliquer à l'oral
**Le responsable :**
- Règles de nettoyage et relevés en retard
- Great Expectations et quarantaine
- Technique de pseudonymisation

**L'autre membre (niveau « comprendre et résumer ») :**
- La différence entre pseudonymisation et anonymisation
- Où vont les lignes rejetées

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
