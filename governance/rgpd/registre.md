# Registre des traitements de données personnelles

> Projet pédagogique : **toutes les données sont fictives**. Le registre est tenu comme pour un vrai distributeur d'électricité à Casablanca.

**Cadre juridique.** Au Maroc, c'est la **loi n° 09-08** relative à la protection des personnes physiques à l'égard du traitement des données à caractère personnel, sous le contrôle de la **CNDP**, qui s'applique. Le module prend le **RGPD** comme référence de bonnes pratiques (registre, minimisation, droit à l'effacement), et ce registre suit sa structure (article 30). Un vrai déploiement passerait par les formalités préalables auprès de la CNDP. Les durées de conservation ci-dessous sont des **propositions** à valider par un juriste.

**Pourquoi une courbe de charge est une donnée personnelle.** Les relevés de 15 minutes d'un compteur révèlent le mode de vie d'un foyer : présence, heures de lever et de coucher, absences. Ils sont rattachés à un client par le contrat. Ce sont donc des données personnelles, même sans nom.

| Champ | T-01 Clients, contrats, compteurs | T-02 Relevés de consommation | T-03 Prévision et surcharges des postes | T-04 Profils de consommation | T-05 Supervision technique |
|---|---|---|---|---|---|
| **Finalité** | Gérer les abonnements, la facturation et les interventions | Mesurer la consommation, contrôler la qualité des relevés | Prévoir la charge de chaque poste à 24 h et prévenir les surcharges | Décrire les habitudes de consommation par client (jour × heure) | Surveiller la fraîcheur des données et l'état des traitements |
| **Base légale (RGPD)** | Exécution du contrat | Exécution du contrat ; obligation légale du distributeur | Intérêt légitime : sûreté et continuité du réseau | Intérêt légitime, ou **consentement** si le profil sert à des offres commerciales | Intérêt légitime |
| **Personnes concernées** | Clients | Clients | Aucune après agrégation par poste (seuil k = 3) | Clients | Aucune |
| **Catégories de données** | Identité, CIN, coordonnées, contrat | Courbe de charge de 15 min, index, tension | Agrégats par poste et par heure | Moyennes par jour de semaine et heure, pseudonymisées | Horodatages, volumes, métriques de modèle |
| **Tables (catalogue)** | `postgres.client`, `contrat`, `compteur`, `intervention`, `bronze_cdc_*`, `silver_client`, `silver_compteur` | `kafka.releve`, `bronze_kafka_releve`, `silver_releve`, `silver_quarantaine_releve` | `gold_fact_*`, `gold_cube_charge`, `ml_results` | `gold_profil_conso_client` | Pushgateway, Prometheus |
| **Destinataires** | Service client, ingénieur données | Ingénieur données, analyste (pseudonymisé) | Analyste, exploitant réseau | Analyste | Équipe technique |
| **Durée de conservation (proposition)** | Durée du contrat, puis archivage pour les obligations comptables ; identité anonymisée sur demande | 24 mois glissants en Silver ; Kafka : rétention à aligner (illimitée aujourd'hui, voir les risques) | 5 ans (historique d'exploitation du réseau, non personnel) | 12 mois glissants, recalculé | 30 jours (Prometheus) |
| **Mesures de sécurité** | Rôles Postgres (moindre privilège), PII seulement en source et en Bronze | Pseudonymisation HMAC-SHA256 en Silver, accès par rôle au lac | Agrégation par poste, seuil k dans les vues `publication` | Pseudonyme, effacement automatisé | Aucune donnée métier |
| **Transfert hors du Maroc** | Non (plan B local) | Non | Non | Non | Non |

## Droits des personnes

| Droit | Comment |
|---|---|
| Accès | Le service client lit la fiche (`sg_service_client`). Le profil T-04 se retrouve par le pseudonyme recalculé (HMAC du `client_id`). |
| Rectification | `UPDATE` des colonnes d'identité dans Postgres (rôle `sg_service_client`) ; propagée par le CDC. |
| Effacement | [procedure_effacement.md](procedure_effacement.md) et `python -m governance.rgpd.effacement`. |
| Opposition (T-04) | Effacement du profil seul : `gold_profil_conso_client`. |

## Risques et points ouverts
1. **Rétention illimitée du topic `releve`** (C-02, pour le rejeu Kappa) : impossible d'y effacer un message. Le client effacé est inscrit dans `silver_effacement_client`, et ses compteurs dans `silver_effacement_compteur` ; Silver l'écarte à chaque calcul, rejeu compris (PR #14 de A).
2. **PII en clair dans la Bronze** (`bronze_cdc_client`, `bronze_cdc_contrat`) : c'est la seule couche du lac qui en contient. Son accès est réservé à l'ingénieur données, et l'effacement la purge.
3. **Topics CDC à rétention illimitée** (`retention.ms=-1` depuis la phase 3, pour le rejeu) : les anciens événements de `smartgrid.public.client` et `smartgrid.public.contrat` gardent les PII en clair **sans limite de durée**, et un rejeu de Bronze les réinsère dans `bronze_cdc_client`. **Traité par A (PR #20)** : Bronze écarte ces événements à l'ingestion pour les clients effacés, rejeu compris. Reste : ils sont lisibles dans Kafka par qui y a accès ; en production, on chiffrerait les PII dans les messages ou on limiterait la rétention des topics CDC.
4. **Ré-identification par agrégat** : un poste avec un seul gros client industriel. Le seuil k = 3 s'applique aux vues de publication.
