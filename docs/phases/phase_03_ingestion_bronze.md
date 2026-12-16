# Phase 3 : Ingestion vers Bronze

> Prérempli à partir de [phase_template.md](../phase_template.md) pendant la phase 0. Le responsable de la phase le complète et le tient à jour.

| Champ | Valeur |
|---|---|
| Responsable | A (Hamza) |
| Appui | B (Btissam) |
| Branche(s) | `feat/a-phase3-ingestion` |
| Créneau prévu | S2 (12 déc.) (voir [planning.md](../planning.md)) |
| Statut | En relecture |

## 1. Objectif
Acheminer les relevés (Kafka) et le CDC Postgres (Debezium) jusqu'aux tables `bronze_*`. En plan B (D-003), Spark Structured Streaming remplace le pont Eventstream : il lit Kafka et écrit en Delta sur MinIO.

## 2. Entrées et contrats consommés
| Contrat | Statut au démarrage | Remarque (mocks ?) |
|---|---|---|
| C-02 Événements | Proposé (pas encore figé) | travail sur le brouillon de A, que A a lui-même produit ; à figer avec B |
| C-03 Postgres CDC | Proposé (pas encore figé) | idem ; le format des événements CDC est précisé dans la section 6 |

## 3. Livrables
- [x] Connecteur Debezium (`ingestion/debezium/connecteur.py`), topics `smartgrid.public.<table>` créés avec rétention illimitée
- [x] Pont Kafka → Delta (`lakehouse/bronze/ingerer.py`), remplace Eventstream en plan B
- [x] Tables `bronze_*` avec les métadonnées d'ingestion (six tables, voir `docs/data_dictionary.md`)
- [x] Contrôle de fidélité `lakehouse/bronze/verifier.py` (code 2 en cas d'écart)

## 4. Comment lancer
Depuis un clone vierge :
Pile démarrée (`docker compose --profile base --profile lac up -d`), puis, depuis la racine :
```powershell
python -m ingestion.debezium.connecteur                 # branche le CDC, une fois
python -m ingestion.generator.generate_data reference --postgres
python -m ingestion.generator.generate_data publier --date-debut 2026-11-30 --date-fin 2026-12-01
docker compose --profile lac exec spark python -m lakehouse.bronze.ingerer --mode une-fois
docker compose --profile lac exec spark python -m lakehouse.bronze.verifier
```
`--mode continu` laisse l'ingestion tourner (lots de 10 s).

## 5. Tests
| Test | Commande | Résultat attendu | Résultat obtenu (date) |
|---|---|---|---|
| Relevé de bout en bout | envoyer un relevé dans `releve`, ingestion en continu | présent en Bronze en quelques secondes | OK : en Bronze 5 s après l'envoi (15/12) |
| CDC | `UPDATE client` dans Postgres, ingestion | événement `u` visible en Bronze | OK : 2 modifications ; la seconde porte `avant` (15/12) |
| Instantané initial | enregistrer le connecteur | 20 postes, 400 clients, 400 contrats, 400 compteurs, 22 interventions | OK (15/12) |
| Fidélité | `python -m lakehouse.bronze.verifier` | lignes Bronze = messages Kafka, 0 doublon, six tables | OK : 40 667 relevés et 1 244 événements CDC (15/12) |
| Rejeu Kappa | `--checkpoint` neuf (relecture depuis le début de Kafka) | aucune ligne ajoutée | OK : mêmes comptes, 0 doublon (15/12) |
| Tests Bronze (Spark) | `docker compose --profile lac exec spark python -m pytest lakehouse/tests` | tout réussi | 11 réussis (15/12) |
| Clone vierge | clone, `preparer_env.py`, pile neuve, commandes de la section 4 | six tables fidèles | OK : 38 285 relevés et 1 240 événements CDC, 0 écart ; 53 + 11 tests réussis (15/12) |
| Tests hors Spark | `python -m pytest ingestion/tests infra/tests lakehouse/tests/test_tables.py` | tout réussi | 53 réussis (15/12) |

## 6. Décisions et contrats produits
Rétention Kafka illimitée (`retention.ms=-1`) sur `releve` et sur les cinq topics CDC, pour le rejeu (phase 10).

Choix de conception :
- **Bronze est une copie fidèle** : une ligne par message, le message d'origine dans `valeur_brute`. Rien n'est corrigé ni dédoublonné ici : les doublons et les valeurs aberrantes de la source arrivent tels quels, Silver s'en charge. Un message illisible est conservé (colonnes typées nulles).
- **Écriture idempotente** : `MERGE` sur (`_kafka_partition`, `_kafka_offset`), insertion seulement si la ligne est absente. Perdre ou changer le point de reprise ne crée donc aucun doublon : c'est ce qui rend le rejeu Kappa sûr.
- **Un seul flux** abonné par motif à `releve` et à `smartgrid.public.*`, réparti en six tables dans `foreachBatch`.
- **CDC** : `REPLICA IDENTITY FULL` sur les cinq tables (ajouté au chargement de `reference --postgres`), pour que `avant` contienne la ligne entière. Dates en jours depuis 1970 dans `avant` et `apres`.
- Le brouillon C-03 est précisé en conséquence (voir [decisions.md](../decisions.md)).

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
| 2026-12-15 | Phase 3 écrite sur les brouillons C-02 et C-03 (non figés) ; Eventstream remplacé par Spark Streaming (D-003). |
| 2026-12-15 | Avant d'avoir `REPLICA IDENTITY FULL`, `avant` était vide pour les colonnes hors clé : corrigé dans le chargement Postgres. |
| 2026-12-16 | Droit à l'effacement : sans filtre, un rejeu remettait dans Bronze un client effacé. Bronze écarte ses événements CDC et ses relevés (`lakehouse/bronze/effacement.py`). Essai sur une pile avec un client effacé : vérificateur et rejeu Kappa au vert ; 63 tests Spark réussis. |
