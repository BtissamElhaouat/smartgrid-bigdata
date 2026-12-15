# Catalogue des données

> Page **générée** par `python -m governance.catalogue` à partir de [catalogue.yaml](catalogue.yaml). Ne pas la modifier à la main.

Sensibilité : 🔴 donnée personnelle directe · 🟠 pseudonyme · 🟡 rattachable à un client · 🟢 agrégat · ⚪ référence · ⚙️ technique.

## Lignage

```mermaid
flowchart LR
  subgraph source
    postgres_client["🔴 postgres.client"]
    postgres_contrat["🔴 postgres.contrat"]
    postgres_compteur["postgres.compteur"]
    postgres_poste["postgres.poste"]
    postgres_intervention["postgres.intervention"]
    kafka_releve["kafka.releve"]
  end
  subgraph bronze
    bronze_kafka_releve["bronze_kafka_releve"]
    bronze_cdc_client["🔴 bronze_cdc_client"]
    bronze_cdc_contrat["🔴 bronze_cdc_contrat"]
    bronze_cdc_compteur["bronze_cdc_compteur"]
    bronze_cdc_intervention["bronze_cdc_intervention"]
    bronze_cdc_poste["bronze_cdc_poste"]
  end
  subgraph silver
    silver_releve["silver_releve"]
    silver_quarantaine_releve["silver_quarantaine_releve"]
    silver_compteur["silver_compteur"]
    silver_client["silver_client"]
    silver_poste["silver_poste"]
    silver_intervention["silver_intervention"]
    silver_effacement_client["silver_effacement_client"]
    silver_effacement_compteur["silver_effacement_compteur"]
  end
  subgraph gold
    gold_dim_poste["gold_dim_poste"]
    gold_dim_temps["gold_dim_temps"]
    gold_fact_conso_horaire["gold_fact_conso_horaire"]
    gold_fact_charge_poste_horaire["gold_fact_charge_poste_horaire"]
    gold_fact_surcharge["gold_fact_surcharge"]
    gold_profil_conso_client["gold_profil_conso_client"]
    gold_cube_charge["gold_cube_charge"]
  end
  subgraph ml
    ml_results["ml_results"]
  end
  kafka_releve --> bronze_kafka_releve
  postgres_client --> bronze_cdc_client
  postgres_contrat --> bronze_cdc_contrat
  postgres_compteur --> bronze_cdc_compteur
  postgres_intervention --> bronze_cdc_intervention
  postgres_poste --> bronze_cdc_poste
  bronze_kafka_releve --> silver_releve
  bronze_kafka_releve --> silver_quarantaine_releve
  bronze_cdc_compteur --> silver_compteur
  bronze_cdc_contrat --> silver_compteur
  bronze_cdc_client --> silver_client
  bronze_cdc_poste --> silver_poste
  bronze_cdc_intervention --> silver_intervention
  silver_compteur --> silver_effacement_compteur
  silver_effacement_client --> silver_effacement_compteur
  silver_poste --> gold_dim_poste
  silver_releve --> gold_fact_conso_horaire
  silver_compteur --> gold_fact_conso_horaire
  silver_client --> gold_fact_conso_horaire
  silver_releve --> gold_fact_charge_poste_horaire
  silver_compteur --> gold_fact_charge_poste_horaire
  silver_poste --> gold_fact_charge_poste_horaire
  gold_fact_charge_poste_horaire --> gold_fact_surcharge
  silver_releve --> gold_profil_conso_client
  silver_compteur --> gold_profil_conso_client
  silver_client --> gold_profil_conso_client
  gold_fact_conso_horaire --> gold_cube_charge
  gold_fact_charge_poste_horaire --> gold_cube_charge
  gold_fact_surcharge --> gold_cube_charge
  gold_dim_poste --> gold_cube_charge
  gold_dim_temps --> gold_cube_charge
  gold_fact_charge_poste_horaire --> ml_results
  gold_fact_conso_horaire --> ml_results
  gold_dim_poste --> ml_results
```

## Tables

| Table | Couche | Propriétaire | Contrat | Traitement RGPD | Effacement | Description |
|---|---|---|---|---|---|---|
| `postgres.client` | source | A | C-03 | T-01 | oui (A) | Clients et coordonnées (données fictives). |
| `postgres.contrat` | source | A | C-03 | T-01 | oui (A) | Contrats d'abonnement (un contrat par compteur). |
| `postgres.compteur` | source | A | C-03 | T-01 |  | Compteurs, rattachés à un contrat et à un poste. |
| `postgres.poste` | source | A | C-03 |  |  | Postes de distribution. |
| `postgres.intervention` | source | A | C-03 | T-01 |  | Interventions techniques sur les compteurs. |
| `kafka.releve` | source | A | C-02 | T-02 |  | Relevés de 15 min des compteurs, rétention illimitée pour le rejeu Kappa. Un message ne peut pas être effacé : la liste d'effacement doit être appliquée au rejeu (voir la procédure d'effacement). |
| `bronze_kafka_releve` | bronze | A | C-02 | T-02 | oui (A) | Copie fidèle des relevés, avec le message brut et les métadonnées Kafka. |
| `bronze_cdc_client` | bronze | A | C-03 | T-01 | oui (A) | Historique CDC de la table client : le JSON avant/après contient les données personnelles EN CLAIR. Seule table du lac autorisée à porter des PII. |
| `bronze_cdc_contrat` | bronze | A | C-03 | T-01 | oui (A) | Historique CDC des contrats ; contient client_id en clair. |
| `bronze_cdc_compteur` | bronze | A | C-03 | T-01 |  | Historique CDC des compteurs (contrat et poste de rattachement). |
| `bronze_cdc_intervention` | bronze | A | C-03 | T-01 |  | Historique CDC des interventions. |
| `bronze_cdc_poste` | bronze | A | C-03 |  |  | Historique CDC des postes. |
| `silver_releve` | silver | A | C-04 | T-02 | oui (A) | Relevés nettoyés (doublons, index, pics), manquants imputés. |
| `silver_quarantaine_releve` | silver | A | C-04 | T-02 | oui (A) | Relevés rejetés par les contrôles qualité, avec les colonnes Bronze et le motif (C-04 proposé par A). |
| `silver_compteur` | silver | A | C-04 | T-01 | oui (A) | Compteurs avec le contrat actif dénormalisé et le client pseudonymisé. |
| `silver_client` | silver | A | C-04 | T-01 | oui (A) | Clients pseudonymisés, sans donnée directement identifiante. |
| `silver_poste` | silver | A | C-04 |  |  | Postes de distribution. |
| `silver_intervention` | silver | A | C-04 | T-01 |  | État courant des interventions sur les compteurs (niveau équipement, comme bronze_cdc_intervention). |
| `silver_effacement_client` | silver | B | C-04 | T-01 |  | Liste des clients effacés (identifiant pseudonymisé et date de la demande), écrite par governance/rgpd/effacement.py. Silver (A) écarte ces clients à chaque calcul, rejeu Kappa compris. |
| `silver_effacement_compteur` | silver | A | C-04 | T-01 |  | Lien compteur → client des clients effacés, avec la période du contrat. Écrit par governance/rgpd/effacement.py avant toute suppression, et complété par Silver à chaque calcul. Silver s'en sert pour écarter les relevés même quand Bronze ne relie plus le compteur au client. |
| `gold_dim_poste` | gold | B | P-01 |  |  | Dimension des postes, capacité convertie en kW. |
| `gold_dim_temps` | gold | B | P-01 |  |  | Calendrier horaire (UTC et heure locale de Casablanca). |
| `gold_fact_conso_horaire` | gold | B | P-01 | T-03 |  | Consommation par poste, type de client et heure. Un segment poste × type avec un seul compteur révèle la consommation d'un client : masquer sous 3 compteurs (seuil k). |
| `gold_fact_charge_poste_horaire` | gold | B | P-01 | T-03 |  | Charge horaire de chaque poste, taux de charge et indicateurs de surcharge. |
| `gold_fact_surcharge` | gold | B | P-01 | T-03 |  | Épisodes de surcharge des postes. |
| `gold_profil_conso_client` | gold | B | P-01 | T-04 | oui (B) | Profil de consommation de chaque client (jour de semaine × heure locale). Seule table Gold au niveau client : cible de la démo d'effacement. |
| `gold_cube_charge` | gold | B | P-01 | T-03 |  | Cube secteur > poste × tranche horaire × type de client, par jour local. |
| `ml_results` | ml | B | P-02 | T-03 |  | Prévisions de charge à 24 h par poste et surcharges prévues. |

## Couche source

### postgres.client

Clients et coordonnées (données fictives).

Traitement : T-01 (Gestion des clients, contrats et compteurs)  
Effacement (par A) : `client_id = '{client_id}'`  

| Colonne | Sensibilité |
|---|---|
| `client_id` | 🔴 pii |
| `prenom` | 🔴 pii |
| `nom` | 🔴 pii |
| `cin` | 🔴 pii |
| `adresse` | 🔴 pii |
| `telephone` | 🔴 pii |
| `email` | 🔴 pii |
| `type_client` | ⚪ référence |

### postgres.contrat

Contrats d'abonnement (un contrat par compteur).

Traitement : T-01 (Gestion des clients, contrats et compteurs)  
Effacement (par A) : `client_id = '{client_id}'`  

| Colonne | Sensibilité |
|---|---|
| `contrat_id` | 🟡 indirect |
| `client_id` | 🔴 pii |
| `puissance_souscrite_kva` | 🟡 indirect |
| `date_debut` | 🟡 indirect |
| `date_fin` | 🟡 indirect |
| `statut` | 🟡 indirect |

### postgres.compteur

Compteurs, rattachés à un contrat et à un poste.

Traitement : T-01 (Gestion des clients, contrats et compteurs)  

| Colonne | Sensibilité |
|---|---|
| `compteur_id` | 🟡 indirect |
| `contrat_id` | 🟡 indirect |
| `poste_id` | ⚪ référence |
| `date_mise_service` | 🟡 indirect |
| `date_resiliation` | 🟡 indirect |

### postgres.poste

Postes de distribution.


| Colonne | Sensibilité |
|---|---|
| `poste_id` | ⚪ référence |
| `poste_nom` | ⚪ référence |
| `secteur` | ⚪ référence |
| `capacite_kva` | ⚪ référence |
| `latitude` | ⚪ référence |
| `longitude` | ⚪ référence |
| `date_mise_service` | ⚪ référence |

### postgres.intervention

Interventions techniques sur les compteurs.

Traitement : T-01 (Gestion des clients, contrats et compteurs)  

| Colonne | Sensibilité |
|---|---|
| `intervention_id` | 🟡 indirect |
| `compteur_id` | 🟡 indirect |
| `type_intervention` | 🟡 indirect |
| `date_ouverture` | 🟡 indirect |
| `date_cloture` | 🟡 indirect |
| `statut` | 🟡 indirect |

### kafka.releve

Relevés de 15 min des compteurs, rétention illimitée pour le rejeu Kappa. Un message ne peut pas être effacé : la liste d'effacement doit être appliquée au rejeu (voir la procédure d'effacement).

Traitement : T-02 (Collecte et qualité des relevés de consommation)  

| Colonne | Sensibilité |
|---|---|
| `compteur_id` | 🟡 indirect |
| `mesure_ts` | 🟡 indirect |
| `emission_ts` | 🟡 indirect |
| `index_kwh` | 🟡 indirect |
| `puissance_kw` | 🟡 indirect |
| `tension_v` | 🟡 indirect |

## Couche bronze

### bronze_kafka_releve

Copie fidèle des relevés, avec le message brut et les métadonnées Kafka.

Sources : `kafka.releve`  
Traitement : T-02 (Collecte et qualité des relevés de consommation)  
Effacement (par A) : `compteur_id = '{compteur_id}' AND mesure_ts >= '{debut}' AND mesure_ts < '{fin}'`  

| Colonne | Sensibilité |
|---|---|
| `cle` | 🟡 indirect |
| `valeur_brute` | 🟡 indirect |
| `compteur_id` | 🟡 indirect |
| `mesure_ts` | 🟡 indirect |
| `emission_ts` | 🟡 indirect |
| `index_kwh` | 🟡 indirect |
| `puissance_kw` | 🟡 indirect |
| `tension_v` | 🟡 indirect |
| `_ingest_ts` | ⚙️ technique |
| `_source` | ⚙️ technique |
| `_kafka_partition` | ⚙️ technique |
| `_kafka_offset` | ⚙️ technique |
| `_kafka_ts` | ⚙️ technique |

### bronze_cdc_client

Historique CDC de la table client : le JSON avant/après contient les données personnelles EN CLAIR. Seule table du lac autorisée à porter des PII.

Sources : `postgres.client`  
Traitement : T-01 (Gestion des clients, contrats et compteurs)  
Effacement (par A) : `coalesce(get_json_object(apres, '$.client_id'), get_json_object(avant, '$.client_id')) = '{client_id}'`  

| Colonne | Sensibilité |
|---|---|
| `cle` | 🔴 pii |
| `valeur_brute` | 🔴 pii |
| `operation` | ⚙️ technique |
| `evenement_ts` | ⚙️ technique |
| `lsn` | ⚙️ technique |
| `avant` | 🔴 pii |
| `apres` | 🔴 pii |
| `_ingest_ts` | ⚙️ technique |
| `_source` | ⚙️ technique |
| `_kafka_partition` | ⚙️ technique |
| `_kafka_offset` | ⚙️ technique |
| `_kafka_ts` | ⚙️ technique |

### bronze_cdc_contrat

Historique CDC des contrats ; contient client_id en clair.

Sources : `postgres.contrat`  
Traitement : T-01 (Gestion des clients, contrats et compteurs)  
Effacement (par A) : `coalesce(get_json_object(apres, '$.client_id'), get_json_object(avant, '$.client_id')) = '{client_id}'`  

| Colonne | Sensibilité |
|---|---|
| `cle` | 🟡 indirect |
| `valeur_brute` | 🔴 pii |
| `operation` | ⚙️ technique |
| `evenement_ts` | ⚙️ technique |
| `lsn` | ⚙️ technique |
| `avant` | 🔴 pii |
| `apres` | 🔴 pii |
| `_ingest_ts` | ⚙️ technique |
| `_source` | ⚙️ technique |
| `_kafka_partition` | ⚙️ technique |
| `_kafka_offset` | ⚙️ technique |
| `_kafka_ts` | ⚙️ technique |

### bronze_cdc_compteur

Historique CDC des compteurs (contrat et poste de rattachement).

Sources : `postgres.compteur`  
Traitement : T-01 (Gestion des clients, contrats et compteurs)  

| Colonne | Sensibilité |
|---|---|
| `cle` | 🟡 indirect |
| `valeur_brute` | 🟡 indirect |
| `operation` | ⚙️ technique |
| `evenement_ts` | ⚙️ technique |
| `lsn` | ⚙️ technique |
| `avant` | 🟡 indirect |
| `apres` | 🟡 indirect |
| `_ingest_ts` | ⚙️ technique |
| `_source` | ⚙️ technique |
| `_kafka_partition` | ⚙️ technique |
| `_kafka_offset` | ⚙️ technique |
| `_kafka_ts` | ⚙️ technique |

### bronze_cdc_intervention

Historique CDC des interventions.

Sources : `postgres.intervention`  
Traitement : T-01 (Gestion des clients, contrats et compteurs)  

| Colonne | Sensibilité |
|---|---|
| `cle` | 🟡 indirect |
| `valeur_brute` | 🟡 indirect |
| `operation` | ⚙️ technique |
| `evenement_ts` | ⚙️ technique |
| `lsn` | ⚙️ technique |
| `avant` | 🟡 indirect |
| `apres` | 🟡 indirect |
| `_ingest_ts` | ⚙️ technique |
| `_source` | ⚙️ technique |
| `_kafka_partition` | ⚙️ technique |
| `_kafka_offset` | ⚙️ technique |
| `_kafka_ts` | ⚙️ technique |

### bronze_cdc_poste

Historique CDC des postes.

Sources : `postgres.poste`  

| Colonne | Sensibilité |
|---|---|
| `cle` | ⚪ référence |
| `valeur_brute` | ⚪ référence |
| `operation` | ⚙️ technique |
| `evenement_ts` | ⚙️ technique |
| `lsn` | ⚙️ technique |
| `avant` | ⚪ référence |
| `apres` | ⚪ référence |
| `_ingest_ts` | ⚙️ technique |
| `_source` | ⚙️ technique |
| `_kafka_partition` | ⚙️ technique |
| `_kafka_offset` | ⚙️ technique |
| `_kafka_ts` | ⚙️ technique |

## Couche silver

### silver_releve

Relevés nettoyés (doublons, index, pics), manquants imputés.

Sources : `bronze_kafka_releve`  
Traitement : T-02 (Collecte et qualité des relevés de consommation)  
Effacement (par A) : `compteur_id = '{compteur_id}' AND mesure_ts >= '{debut}' AND mesure_ts < '{fin}'`  

| Colonne | Sensibilité |
|---|---|
| `compteur_id` | 🟡 indirect |
| `mesure_ts` | 🟡 indirect |
| `index_kwh` | 🟡 indirect |
| `puissance_kw` | 🟡 indirect |
| `tension_v` | 🟡 indirect |
| `est_impute` | ⚙️ technique |

### silver_quarantaine_releve

Relevés rejetés par les contrôles qualité, avec les colonnes Bronze et le motif (C-04 proposé par A).

Sources : `bronze_kafka_releve`  
Traitement : T-02 (Collecte et qualité des relevés de consommation)  
Effacement (par A) : `compteur_id = '{compteur_id}' AND ref_ts >= '{debut}' AND ref_ts < '{fin}'`  

| Colonne | Sensibilité |
|---|---|
| `cle` | 🟡 indirect |
| `valeur_brute` | 🟡 indirect |
| `compteur_id` | 🟡 indirect |
| `mesure_ts` | 🟡 indirect |
| `emission_ts` | 🟡 indirect |
| `index_kwh` | 🟡 indirect |
| `puissance_kw` | 🟡 indirect |
| `tension_v` | 🟡 indirect |
| `_ingest_ts` | ⚙️ technique |
| `_source` | ⚙️ technique |
| `_kafka_partition` | ⚙️ technique |
| `_kafka_offset` | ⚙️ technique |
| `_kafka_ts` | ⚙️ technique |
| `motif` | ⚙️ technique |
| `ref_ts` | 🟡 indirect |
| `quarantaine_ts` | ⚙️ technique |

### silver_compteur

Compteurs avec le contrat actif dénormalisé et le client pseudonymisé.

Sources : `bronze_cdc_compteur`, `bronze_cdc_contrat`  
Traitement : T-01 (Gestion des clients, contrats et compteurs)  
Effacement (par A) : `client_pseudo_id = '{client_pseudo_id}'`  

| Colonne | Sensibilité |
|---|---|
| `compteur_id` | 🟡 indirect |
| `poste_id` | ⚪ référence |
| `client_pseudo_id` | 🟠 pseudonyme |
| `date_mise_service` | 🟡 indirect |
| `date_resiliation` | 🟡 indirect |

### silver_client

Clients pseudonymisés, sans donnée directement identifiante.

Sources : `bronze_cdc_client`  
Traitement : T-01 (Gestion des clients, contrats et compteurs)  
Effacement (par A) : `client_pseudo_id = '{client_pseudo_id}'`  

| Colonne | Sensibilité |
|---|---|
| `client_pseudo_id` | 🟠 pseudonyme |
| `type_client` | ⚪ référence |

### silver_poste

Postes de distribution.

Sources : `bronze_cdc_poste`  

| Colonne | Sensibilité |
|---|---|
| `poste_id` | ⚪ référence |
| `poste_nom` | ⚪ référence |
| `secteur` | ⚪ référence |
| `capacite_kva` | ⚪ référence |
| `latitude` | ⚪ référence |
| `longitude` | ⚪ référence |
| `date_mise_service` | ⚪ référence |

### silver_intervention

État courant des interventions sur les compteurs (niveau équipement, comme bronze_cdc_intervention).

Sources : `bronze_cdc_intervention`  
Traitement : T-01 (Gestion des clients, contrats et compteurs)  

| Colonne | Sensibilité |
|---|---|
| `intervention_id` | 🟡 indirect |
| `compteur_id` | 🟡 indirect |
| `type_intervention` | 🟡 indirect |
| `date_ouverture` | 🟡 indirect |
| `date_cloture` | 🟡 indirect |
| `statut` | 🟡 indirect |

### silver_effacement_client

Liste des clients effacés (identifiant pseudonymisé et date de la demande), écrite par governance/rgpd/effacement.py. Silver (A) écarte ces clients à chaque calcul, rejeu Kappa compris.

Traitement : T-01 (Gestion des clients, contrats et compteurs)  
Conservée malgré l'effacement : Preuve de l'effacement et seul moyen d'empêcher qu'un rejeu du journal Kafka ne fasse réapparaître le client. Ne contient aucune donnée de consommation.  

| Colonne | Sensibilité |
|---|---|
| `client_pseudo_id` | 🟠 pseudonyme |
| `demande_ts` | ⚙️ technique |

### silver_effacement_compteur

Lien compteur → client des clients effacés, avec la période du contrat. Écrit par governance/rgpd/effacement.py avant toute suppression, et complété par Silver à chaque calcul. Silver s'en sert pour écarter les relevés même quand Bronze ne relie plus le compteur au client.

Sources : `silver_compteur`, `silver_effacement_client`  
Traitement : T-01 (Gestion des clients, contrats et compteurs)  
Conservée malgré l'effacement : Indispensable au filtre de Silver tant que le journal Kafka peut être rejoué. Pseudonymisé, sans donnée de consommation.  

| Colonne | Sensibilité |
|---|---|
| `compteur_id` | 🟡 indirect |
| `client_pseudo_id` | 🟠 pseudonyme |
| `date_mise_service` | 🟡 indirect |
| `date_resiliation` | 🟡 indirect |

## Couche gold

### gold_dim_poste

Dimension des postes, capacité convertie en kW.

Sources : `silver_poste`  

| Colonne | Sensibilité |
|---|---|
| `poste_id` | ⚪ référence |
| `poste_nom` | ⚪ référence |
| `secteur` | ⚪ référence |
| `capacite_kva` | ⚪ référence |
| `capacite_kw` | ⚪ référence |
| `latitude` | ⚪ référence |
| `longitude` | ⚪ référence |
| `date_mise_service` | ⚪ référence |

### gold_dim_temps

Calendrier horaire (UTC et heure locale de Casablanca).


| Colonne | Sensibilité |
|---|---|
| `heure_ts` | ⚪ référence |
| `heure_locale` | ⚪ référence |
| `date` | ⚪ référence |
| `heure` | ⚪ référence |
| `tranche_horaire` | ⚪ référence |
| `jour_semaine` | ⚪ référence |
| `est_weekend` | ⚪ référence |
| `est_ferie` | ⚪ référence |
| `mois` | ⚪ référence |
| `saison` | ⚪ référence |

### gold_fact_conso_horaire

Consommation par poste, type de client et heure. Un segment poste × type avec un seul compteur révèle la consommation d'un client : masquer sous 3 compteurs (seuil k).

Sources : `silver_releve`, `silver_compteur`, `silver_client`  
Traitement : T-03 (Prévision de charge et détection des surcharges des postes)  
Seuil k : afficher seulement si `nb_compteurs_actifs` ≥ 3  

| Colonne | Sensibilité |
|---|---|
| `poste_id` | ⚪ référence |
| `heure_ts` | ⚪ référence |
| `type_client` | ⚪ référence |
| `date` | ⚪ référence |
| `energie_kwh` | 🟢 agrégé |
| `puissance_max_kw` | 🟢 agrégé |
| `puissance_moy_kw` | 🟢 agrégé |
| `nb_compteurs_actifs` | 🟢 agrégé |
| `nb_releves` | 🟢 agrégé |
| `nb_releves_imputes` | 🟢 agrégé |
| `taux_completude_pct` | 🟢 agrégé |

### gold_fact_charge_poste_horaire

Charge horaire de chaque poste, taux de charge et indicateurs de surcharge.

Sources : `silver_releve`, `silver_compteur`, `silver_poste`  
Traitement : T-03 (Prévision de charge et détection des surcharges des postes)  

| Colonne | Sensibilité |
|---|---|
| `poste_id` | ⚪ référence |
| `heure_ts` | ⚪ référence |
| `date` | ⚪ référence |
| `energie_kwh` | 🟢 agrégé |
| `charge_max_kw` | 🟢 agrégé |
| `charge_moy_kw` | 🟢 agrégé |
| `capacite_kw` | ⚪ référence |
| `taux_charge_max_pct` | 🟢 agrégé |
| `taux_charge_moy_pct` | 🟢 agrégé |
| `est_surcharge` | 🟢 agrégé |
| `est_alerte` | 🟢 agrégé |
| `duree_surcharge_min` | 🟢 agrégé |

### gold_fact_surcharge

Épisodes de surcharge des postes.

Sources : `gold_fact_charge_poste_horaire`  
Traitement : T-03 (Prévision de charge et détection des surcharges des postes)  

| Colonne | Sensibilité |
|---|---|
| `surcharge_id` | ⚙️ technique |
| `poste_id` | ⚪ référence |
| `debut_ts` | ⚪ référence |
| `fin_ts` | ⚪ référence |
| `date` | ⚪ référence |
| `tranche_horaire` | ⚪ référence |
| `duree_min` | 🟢 agrégé |
| `taux_charge_pic_pct` | 🟢 agrégé |
| `energie_excedentaire_kwh` | 🟢 agrégé |

### gold_profil_conso_client

Profil de consommation de chaque client (jour de semaine × heure locale). Seule table Gold au niveau client : cible de la démo d'effacement.

Sources : `silver_releve`, `silver_compteur`, `silver_client`  
Traitement : T-04 (Profils de consommation des clients)  
Effacement (par B) : `client_pseudo_id = '{client_pseudo_id}'`  

| Colonne | Sensibilité |
|---|---|
| `client_pseudo_id` | 🟠 pseudonyme |
| `type_client` | ⚪ référence |
| `jour_semaine` | ⚪ référence |
| `heure` | ⚪ référence |
| `conso_moy_kwh` | 🟡 indirect |
| `puissance_max_kw` | 🟡 indirect |
| `nb_heures_observees` | 🟡 indirect |

### gold_cube_charge

Cube secteur > poste × tranche horaire × type de client, par jour local.

Sources : `gold_fact_conso_horaire`, `gold_fact_charge_poste_horaire`, `gold_fact_surcharge`, `gold_dim_poste`, `gold_dim_temps`  
Traitement : T-03 (Prévision de charge et détection des surcharges des postes)  

| Colonne | Sensibilité |
|---|---|
| `date` | ⚪ référence |
| `secteur` | ⚪ référence |
| `poste_id` | ⚪ référence |
| `tranche_horaire` | ⚪ référence |
| `type_client` | ⚪ référence |
| `niveau_id` | ⚙️ technique |
| `niveau_agregation` | ⚙️ technique |
| `energie_kwh` | 🟢 agrégé |
| `puissance_max_kw` | 🟢 agrégé |
| `taux_charge_max_pct` | 🟢 agrégé |
| `nb_heures_surcharge` | 🟢 agrégé |
| `nb_heures_alerte` | 🟢 agrégé |
| `nb_surcharges` | 🟢 agrégé |

## Couche ml

### ml_results

Prévisions de charge à 24 h par poste et surcharges prévues.

Sources : `gold_fact_charge_poste_horaire`, `gold_fact_conso_horaire`, `gold_dim_poste`  
Traitement : T-03 (Prévision de charge et détection des surcharges des postes)  

| Colonne | Sensibilité |
|---|---|
| `poste_id` | ⚪ référence |
| `cible_ts` | ⚪ référence |
| `scoring_ts` | ⚙️ technique |
| `horizon_h` | ⚙️ technique |
| `charge_prevue_kw` | 🟢 agrégé |
| `taux_charge_prevu_pct` | 🟢 agrégé |
| `est_surcharge_prevue` | 🟢 agrégé |
| `seuil_decision_pct` | ⚙️ technique |
| `charge_reelle_kw` | 🟢 agrégé |
| `taux_charge_reel_pct` | 🟢 agrégé |
| `model_name` | ⚙️ technique |
| `model_version` | ⚙️ technique |
| `run_id` | ⚙️ technique |

## Traitements du registre RGPD

- **T-01** : Gestion des clients, contrats et compteurs
- **T-02** : Collecte et qualité des relevés de consommation
- **T-03** : Prévision de charge et détection des surcharges des postes
- **T-04** : Profils de consommation des clients
- **T-05** : Supervision technique de la plateforme
