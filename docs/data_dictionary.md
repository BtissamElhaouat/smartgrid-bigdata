# Dictionnaire de données

Toutes les identités sont fictives (CIN préfixées `ZZ`, e-mails en `example.com`).
**PII** : champ personnel, à pseudonymiser en Silver.

## Événement relevé (topic `releve`, clé `compteur_id`)

| Champ | Type | Unité | Description |
|---|---|---|---|
| compteur_id | chaîne | | `CPT-000001` |
| mesure_ts | ISO 8601 UTC | | **début** du pas de 15 min (:00, :15, :30, :45) |
| emission_ts | ISO 8601 UTC | | heure d'envoi : fin du pas + 1 à 30 s, ou + 1 à 48 h pour un retard |
| index_kwh | décimal | kWh | index cumulé à la **fin** du pas |
| puissance_kw | décimal | kW | puissance active moyenne sur le pas |
| tension_v | décimal | V | tension |

Aucun champ n'est nul. Les fichiers `data/historique/mois=AAAA-MM/releve.parquet` ont les mêmes colonnes, avec des horodatages typés.

## poste (clé `poste_id`)

| Champ | Type | Description |
|---|---|---|
| poste_id | chaîne | `PST-001` |
| poste_nom | chaîne | nom du poste |
| secteur | chaîne | quartier de Casablanca |
| capacite_kva | décimal (kVA) | capacité nominale ; en kW : × 0,9 |
| latitude, longitude | décimal | position approximative |
| date_mise_service | date | |

## client (clé `client_id`)

| Champ | Type | PII |
|---|---|---|
| client_id | chaîne | |
| prenom, nom | chaîne | oui |
| cin | chaîne | oui |
| adresse | chaîne | oui |
| telephone | chaîne | oui |
| email | chaîne | oui |
| type_client | `residentiel`, `commercial`, `industriel` | |

## contrat (clé `contrat_id`)

| Champ | Type | Description |
|---|---|---|
| client_id | chaîne | titulaire (→ client) |
| puissance_souscrite_kva | entier (kVA) | |
| date_debut | date | |
| date_fin | date, nulle si en cours | |
| statut | `actif`, `suspendu` | |

## compteur (clé `compteur_id`)

| Champ | Type | Description |
|---|---|---|
| contrat_id | chaîne | → contrat (un contrat et un client par compteur) |
| poste_id | chaîne | → poste |
| date_mise_service | date | |
| date_resiliation | date, nulle | |

## intervention (clé `intervention_id`)

| Champ | Type | Description |
|---|---|---|
| compteur_id | chaîne | → compteur |
| type_intervention | `installation`, `maintenance`, `releve_manuel`, `panne` | |
| date_ouverture | date | |
| date_cloture | date, nulle si ouverte | |
| statut | `ouverte`, `cloturee` | |

## Anomalies injectées

| type_anomalie | Taux | Forme |
|---|---|---|
| manquant | 0,8 % | ligne absente |
| doublon | 0,5 % | même (`compteur_id`, `mesure_ts`) deux fois |
| retard | 0,5 % | émis 1 à 48 h après la fin du pas |
| index_incoherent | 0,2 % | index négatif ou inférieur au précédent |
| pic | 0,1 % | puissance multipliée par 3 à 6, index inchangé |

La vérité (`compteur_id`, `mesure_ts`, `type_anomalie`) est écrite dans `data/verite/anomalies.parquet` (historique) et `data/verite/anomalies_direct.jsonl` (direct). Elle sert à vérifier Silver et n'entre pas dans la chaîne.

## Tables Bronze (Delta, `s3a://lake/bronze/<table>`)

Copie fidèle de Kafka : une ligne par message, jamais corrigée ni dédoublonnée. Le message d'origine reste dans `valeur_brute` ; les colonnes typées sont une lecture de confort (nulles si le message est illisible : Silver le met en quarantaine). Une ligne est identifiée par (`_kafka_partition`, `_kafka_offset`) et n'est insérée qu'une fois, même si l'on rejoue Kafka.

Exception (droit à l'effacement, contrat C-04) : les messages des clients inscrits dans `silver_effacement_client` ne sont pas écrits en Bronze (`client`, `contrat` et leurs relevés). Ils restent dans Kafka.

Métadonnées d'ingestion, communes à toutes les tables :

| Colonne | Type | Description |
|---|---|---|
| `_ingest_ts` | timestamp UTC | instant d'écriture en Bronze |
| `_source` | chaîne | topic Kafka d'origine |
| `_kafka_partition`, `_kafka_offset` | entier, entier long | position du message ; clé d'idempotence |
| `_kafka_ts` | timestamp UTC | horodatage Kafka du message |

`bronze_kafka_releve` (topic `releve`) : `cle`, `valeur_brute`, puis `compteur_id`, `mesure_ts`, `emission_ts`, `index_kwh`, `puissance_kw`, `tension_v` (types de l'événement relevé ci-dessus).

`bronze_cdc_<entite>` pour `poste`, `client`, `contrat`, `compteur`, `intervention` (topics `smartgrid.public.<table>`) :

| Colonne | Description |
|---|---|
| `cle`, `valeur_brute` | clé et enveloppe Debezium d'origine |
| `operation` | `r` instantané initial, `c` création, `u` modification, `d` suppression |
| `evenement_ts` | instant de la transaction dans Postgres (UTC) |
| `lsn` | position dans le journal WAL (ordonne les changements d'une même table) |
| `avant`, `apres` | ligne avant et après le changement, en JSON ; `avant` est nul à la création, `apres` à la suppression |

Dans `avant` et `apres`, les dates sont des entiers (jours depuis le 1er janvier 1970) : Silver les convertit.

## Tables Silver (Delta, `s3a://lake/silver/<table>`)

Colonnes, clés et règles : contrat C-04 dans [decisions.md](decisions.md). Aucun identifiant direct n'y figure : `client_id` est remplacé par `client_pseudo_id` (HMAC-SHA256 du `client_id` avec le sel de `.env`).

`silver_quarantaine_releve` : relevés écartés, avec `motif` (`compteur_invalide`, `champ_manquant`, `horodatage_non_aligne`, `emission_incoherente`, `puissance_hors_plage`, `tension_hors_plage`, `index_negatif`, `doublon`, `index_decroissant`, `pic_puissance`), `ref_ts` (`mesure_ts`, ou l'horodatage Kafka si le message est illisible) et `quarantaine_ts`.
