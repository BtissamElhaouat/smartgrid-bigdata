# Phase 3 : Ingestion vers Bronze

> Prérempli à partir de [phase_template.md](../phase_template.md) pendant la phase 0. Le responsable de la phase le complète et le tient à jour.

| Champ | Valeur |
|---|---|
| Responsable | A (Hamza) |
| Appui | B (Btissam) |
| Branche(s) | `feat/a-phase3-ingestion` |
| Créneau prévu | S2 (12 déc.) (voir [planning.md](../planning.md)) |
| Statut | À faire |

## 1. Objectif
Acheminer les relevés (Kafka) et le CDC Postgres (Debezium) jusqu'aux tables `bronze_*` via le pont Kafka → Eventstream.

## 2. Entrées et contrats consommés
| Contrat | Statut au démarrage | Remarque (mocks ?) |
|---|---|---|
| C-02 Événements | à vérifier au démarrage |  |
| C-03 Postgres CDC | à vérifier au démarrage |  |

## 3. Livrables
- [ ] Connecteur Debezium
- [ ] Pont Kafka → Eventstream
- [ ] Tables `bronze_*` avec les métadonnées d'ingestion

## 4. Comment lancer
Depuis un clone vierge :
```bash
# à définir par A
```

## 5. Tests
| Test | Commande | Résultat attendu | Résultat obtenu (date) |
|---|---|---|---|
| Relevé de bout en bout | `produire un relevé et le lire en Bronze` | présent en Bronze en quelques minutes |  |
| CDC | `UPDATE sur un client dans Postgres` | événement visible en Bronze |  |

## 6. Décisions et contrats produits
Rétention Kafka (pour le rejeu, phase 10). Voir [decisions.md](../decisions.md).

## 7. Ce que chacun doit savoir expliquer à l'oral
**Le responsable :**
- Fonctionnement de Debezium (journal WAL, topics)
- Le pont vers Eventstream
- Pourquoi Bronze est une copie fidèle

**L'autre membre (niveau « comprendre et résumer ») :**
- Le chemin d'un relevé du compteur à Bronze
- Ce qu'est le CDC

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
