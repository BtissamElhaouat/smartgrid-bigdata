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
| Topic Kafka `releve` | Non modifiable | Le client est inscrit dans `silver_effacement_client` et ses compteurs dans `silver_effacement_compteur` : Silver l'écarte à chaque calcul, rejeu compris (PR #14 de A) |
| Topics CDC Kafka (`smartgrid.public.client`, `smartgrid.public.contrat`) | **Non modifiables : limite connue** | Rétention illimitée : les anciens événements portent les PII en clair. Depuis la PR #20 de A, un rejeu de Bronze **ne les réinsère plus** pour un client inscrit dans la liste. Ils restent lisibles dans Kafka par qui y a accès : limite connue, voir « Limites » |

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
   - lit les compteurs du client et leurs périodes dans `silver_compteur` et dans `silver_effacement_compteur` (une seconde exécution les retrouve donc, même si Silver a déjà retiré le client) ;
   - inscrit le pseudonyme dans `silver_effacement_client` et les compteurs dans `silver_effacement_compteur`, **avant toute suppression** : sinon, une fois `bronze_cdc_contrat` purgée, Silver ne pourrait plus relier les compteurs au client et réécrirait ses relevés lors d'un rejeu ;
   - lance un `DELETE` dans chaque table ;
   - lance un `VACUUM` : sans lui, les anciennes versions Delta restent lisibles par **time travel** ;
   - vérifie, table par table, qu'il ne reste aucune ligne, ni dans la version actuelle ni dans la version d'avant l'effacement.

   La période d'un compteur va de `date_mise_service` à `date_resiliation` **incluse**, comme dans le filtre de Silver.
4. **Consigner** la demande et le résultat (date, pseudonyme, sortie du script) dans le journal du service client. Code de retour : `0` effacement vérifié, `2` une vérification a échoué.

## Pourquoi `VACUUM` avec 0 heure seulement pour la démonstration
Par défaut, Delta garde les fichiers supprimés 7 jours (`RETAIN 168 HOURS`), pour qu'une lecture en cours ne casse pas et qu'on puisse revenir en arrière. Ramener cette durée à 0 rend l'effacement immédiat, mais une requête lancée pendant le VACUUM peut échouer. En production, on garderait 7 jours, ce qui reste compatible avec le délai d'un mois prévu pour répondre à une demande.

## Limites
- **Topics CDC à rétention illimitée** : Kafka ne sait pas supprimer un message isolé d'un topic non compacté. Deux pistes, à décider avec A : (1) Bronze écarte, à l'ingestion, les événements CDC des clients inscrits dans la liste (même HMAC) ; (2) une rétention limitée des topics CDC (par exemple 30 jours), un rejeu complet repartant d'un nouvel instantané Debezium. **Résolu par A (PR #20, piste 1)** : Bronze écarte à l'ingestion, rejeu compris, les événements CDC et les relevés des clients inscrits. Les messages restent en clair dans les topics Kafka : limite à signaler dans le rapport.
- Un relevé illisible n'est écarté par Silver que si son `compteur_id` est reconnu ; la quarantaine hors de la fenêtre recalculée est purgée par ce script.

## État
- Plan, règles du catalogue et pseudonymisation : testés (`pytest governance/tests`).
- **Exécution réelle réussie le 16/12** sur les tables de A (voir le document de la phase 9) : 0 ligne du client dans les 8 tables, y compris par time travel.
- Pour montrer l'effet, compter les lignes du client avant et après :
  ```bash
  docker compose exec spark python -m governance.rgpd.etat_client --client-id CLI-000123
  ```
- Depuis la PR #20 de A, Bronze écarte aussi les clients effacés lors d'un rejeu, et Silver ne garde pas le compteur sans client : vérifié le 16/12 (Silver au vert, client à 0 partout).
