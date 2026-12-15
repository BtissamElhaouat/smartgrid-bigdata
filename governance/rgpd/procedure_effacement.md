# Procédure d'effacement d'un client

Elle répond au droit à l'effacement (RGPD, article 17 ; loi 09-08, droit d'opposition et de suppression) et au risque **R-10**. Les tables à purger ne sont pas listées à la main : elles sont **déduites du catalogue** (une table qui déclare une règle `effacement`). Une nouvelle table client ne peut donc pas être oubliée : sans règle d'effacement, le catalogue est refusé.

## Ce qui est effacé, et ce qui reste

| Données | Action | Pourquoi |
|---|---|---|
| Identité dans Postgres (`client`) | **Anonymisée** : nom, prénom, CIN, adresse, téléphone et e-mail mis à NULL (A, rôle `sg_service_client`) | `contrat` et `compteur` référencent `client` : la ligne ne peut pas être supprimée, et l'historique des contrats peut relever d'une obligation comptable |
| Historique CDC en Bronze (`bronze_cdc_client`, `bronze_cdc_contrat`) | Supprimé, avant comme après | Il contient les PII en clair, y compris dans l'événement de mise à jour |
| Relevés du client (Bronze, Silver, quarantaine) | Supprimés, **seulement pendant la période où le compteur lui appartenait** | Le compteur peut ensuite appartenir à un autre client |
| `silver_client`, `silver_compteur` | Supprimés (par pseudonyme) | |
| `gold_profil_conso_client` | Supprimé (par pseudonyme) | Seule table Gold au niveau client |
| Agrégats Gold par poste, cube, `ml_results`, modèle | **Conservés** | Agrégés sur plusieurs compteurs (seuil k = 3) : ce ne sont plus des données personnelles |
| Topic Kafka `releve` | Non modifiable | Le client est inscrit dans `silver_effacement_client` : Silver l'écarte, en temps normal comme lors d'un rejeu |

## Étapes

1. **(A) Anonymiser la fiche** dans Postgres et attendre que l'événement CDC arrive en Bronze.
2. **(B) Afficher le plan** et le faire relire :
   ```bash
   PSEUDONYME_SEL=<sel de .env> python -m governance.rgpd.effacement --client-id CLI-000123
   ```
3. **(A et B) Exécuter** dans le conteneur Spark :
   ```bash
   docker exec -w /work smartgrid-spark-1 python -m governance.rgpd.effacement \
       --client-id CLI-000123 --executer --racine s3a://lake --vacuum-heures 0
   ```
   Le script :
   - lit les compteurs du client et leurs périodes dans `silver_compteur`, **avant** de la purger ;
   - lance un `DELETE` dans chaque table ;
   - lance un `VACUUM` : sans lui, les anciennes versions Delta restent lisibles par **time travel** ;
   - vérifie, table par table, qu'il ne reste aucune ligne, ni dans la version actuelle ni dans la version d'avant l'effacement ;
   - inscrit le pseudonyme dans `silver_effacement_client`.
4. **Consigner** la demande et le résultat (date, pseudonyme, sortie du script) dans le journal du service client. Code de retour : `0` effacement vérifié, `2` une vérification a échoué.

## Pourquoi `VACUUM` avec 0 heure seulement pour la démonstration
Par défaut, Delta garde les fichiers supprimés 7 jours (`RETAIN 168 HOURS`), pour qu'une lecture en cours ne casse pas et qu'on puisse revenir en arrière. Ramener cette durée à 0 rend l'effacement immédiat, mais une requête lancée pendant le VACUUM peut échouer. En production, on garderait 7 jours, ce qui reste compatible avec le délai d'un mois prévu pour répondre à une demande.

## État
- Plan, règles du catalogue et pseudonymisation : testés (`pytest governance/tests`).
- **Exécution réelle à faire avec A** sur ses tables Bronze et Silver, dès que la phase 4 (Silver) existe. Elle suppose que Silver calcule `client_pseudo_id` avec la même formule : HMAC-SHA256 hexadécimal du `client_id`, avec `PSEUDONYME_SEL` (proposition pour C-04).
