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
