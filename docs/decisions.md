# Décisions et contrats d'interface

Ce fichier est la **source de vérité** des accords entre A (Hamza) et B (Btissam). Personne ne développe sur un contrat qui n'est pas **Figé**, sauf avec des mocks conformes à son brouillon, ce qu'on signale dans le document de phase.

**Statuts :**
- `Proposé` : un brouillon existe ; il reste à discuter.
- `À figer` : le contenu est attendu à la date indiquée.
- `Figé` : validé par les deux membres, avec la date et la mention « validé A / validé B ».
- `Révisé` : modifié après avoir été figé. On ajoute une ligne à l'historique du contrat et on prévient l'autre membre.

Une modification d'un contrat figé passe par une PR relue par l'autre membre.

---

## Sommaire

| ID | Objet | De → vers | Échéance | Statut |
|---|---|---|---|---|
| D-001 à D-007 | Décisions d'architecture et d'organisation | binôme | 11 déc. | Proposé (**D-003 : plan B local décidé le 10/12**) |
| D-008 | Catalogue versionné et vérifié par des règles (phase 9) | B | 16 déc. | Proposé |
| C-01 | Services Docker | A → B | fin phase 1 (11 déc.) | **Validé par B avec réserves** (15/12) |
| C-02 | Événements compteurs | A → B | fin phase 2 (12 déc.) | **Figé** (15/12, proposé A, validé B) |
| C-03 | Tables Postgres (CDC) | A → B | fin phase 2 (12 déc.) | **Figé** (15/12, proposé A, validé B) |
| C-04 | Tables Silver | A → B | fin phase 4 (13 déc.) | **Proposé** par A (15/12), précisions de B (15/12) |
| C-05 | Jobs appelables par Airflow | A → B | fin phase 7 (15 déc.) | **Figé** (16/12, run réel) |
| C-06 | Métriques de supervision | B → A | fin phase 7 (15 déc.) | **Figé** (16/12, implémenté, utilisé par A) |
| P-01 | Schéma Gold et cube | B (info A) | fin phase 5 (13 déc.) | **Proposé**, implémenté sur mocks |
| P-02 | Table `ml_results` | B (info A) | fin phase 6 (15 déc.) | **Proposé** (révisé le 10/12, ci-dessous) |

Les dates suivent le calendrier compressé de [planning.md](planning.md) (rendu le 20 décembre 2026).

---

## Modèle de contrat d'interface

Copier ce bloc pour chaque nouveau contrat.

```markdown
## C-XX : <objet>

| Champ | Valeur |
|---|---|
| Fournisseur → consommateur | A → B |
| Échéance | fin phase N (date) |
| Statut | À figer / Proposé / Figé (date, validé A / validé B) / Révisé |
| Emplacement de référence | fichier de schéma, notebook, topic… |

### Contenu
<schéma : nom, type, unité, nullable, description ; exemples>

### Garanties
<fréquence, latence, unicité, ordre, valeurs possibles, gestion des erreurs>

### Hors contrat
<ce que le consommateur ne doit pas supposer>

### Exemple
<payload ou ligne d'exemple>

### Historique
| Date | Changement | Auteur | Validé par |
|---|---|---|---|
```

---

## Décisions d'architecture et d'organisation

### D-001 : Architecture Kappa (Proposé)
Un seul chemin, le flux : toutes les données, y compris le CDC Postgres, passent par Kafka. Pour retraiter l'historique, on rejoue le journal Kafka depuis un offset ou une date, avec une rétention suffisante et des écritures idempotentes en Bronze et Silver. Nous écartons Lambda pour ne pas maintenir deux codes (batch et flux) pour la même logique, ce qui compte avec deux personnes et un délai court.

### D-002 : Médaillon Bronze → Silver → Gold au format Delta (Proposé)
Le format Delta apporte les transactions ACID, le time travel (utile pour le rejeu et l'audit) ainsi que `DELETE` et `VACUUM` (utiles pour l'effacement RGPD).

### D-003 : Plateforme : **bascule sur le plan B local** (décidé par B le 10/12, à confirmer par A)
Cible initiale : Docker Compose en local + Fabric. Le go/no-go était prévu le 11 déc. à 18 h ; le test a été fait le 10 déc.

**Résultat du test Fabric (10/12, compte EMSI, tenant « École Marocaine… ») :**

| Élément | Résultat |
|---|---|
| Essai Fabric (« Version d'évaluation de Fabric », 59 jours) | ✅ actif |
| Espace de travail `smartgrid` en licence d'évaluation Fabric | ✅ créé |
| Lakehouse `lh_smartgrid` (schémas activés, `dbo` par défaut) | ✅ créé |
| Notebook rattaché au Lakehouse | ✅ créé |
| Eventstream `es_test_smartgrid` (sans source) | ✅ créé ; ingestion de bout en bout **non testée** |
| **Exécution d'une cellule Spark** | ❌ `SparkCoreError/FailedToAcquireSession` : « Livy session has failed… forbidden… validating user with Azure AD ». **Code AADSTS500014** (source SparkCoreService), reproduit 2 fois |
| Test du fuseau `Africa/Casablanca` sur Fabric | ❌ impossible, faute de session Spark |

**Diagnostic :** AADSTS500014 signifie que le *service principal* de la ressource appelée est **désactivé dans le tenant** (Entra ID) : application d'entreprise désactivée par l'administrateur, ou abonnement associé expiré. Seul l'admin du tenant EMSI peut corriger.

**Décision :** sans Spark sur Fabric, il n'y a ni Silver, ni Gold, ni ML dans Fabric. On passe au **plan B local** :
- **Stockage** : MinIO (S3) + Delta Lake ; tables `bronze_*`, `silver_*`, `gold_*` et `ml_results` au format Delta.
- **Traitement** : Spark 3.5 + delta-spark 3.2 en PySpark, **dans un conteneur Linux** du Compose. Sous Windows, Spark ne peut pas écrire de fichiers sans `winutils.exe`, que nous n'installons pas ; en local Windows, on teste en mémoire.
- **Ingestion** : Kafka → Spark Structured Streaming → Bronze (à la place du pont vers Eventstream).
- **ML** : Spark MLlib + serveur MLflow (artefacts sur MinIO).
- **Restitution** : voir D-007.
- **Orchestration** : Airflow lance des `spark-submit` (ou `docker exec`) au lieu de l'API Fabric (C-05).

Le code de B est portable (Spark SQL paramétré, `analytics.build`) : il tournera aussi sur Fabric si Spark y est débloqué.

**Fabric reste une option** si l'admin EMSI débloque AADSTS500014 **avant le 14/12**. Après cette date, on reste sur le plan B jusqu'au rendu (pas de bascule tardive, R-00). Le rapport présentera le test Fabric, l'erreur et la décision : c'est un vrai retour d'expérience d'architecture hybride.

**À tester en parallèle (15 min, sans engagement)** pour garder une part de Fabric :
1. un notebook en langage **Python** (et non PySpark) : il ne passe peut-être pas par Livy ;
2. l'envoi d'un fichier Parquet ou Delta dans `lh_smartgrid/Files` (interface web ou OneLake), puis l'affichage via le point de terminaison SQL du Lakehouse.

Si (2) fonctionne, la Gold calculée en local peut être publiée dans OneLake pour un rapport Power BI dans Fabric (variante « hybride allégée »).

### D-004 : Conventions de nommage (Proposé)
Celles de la section 4.1 de `CLAUDE.md`.

### D-005 : Organisation Git (Proposé)
Une branche par personne et par phase, des PR relues par l'autre membre, chacun commite sous sa propre identité, et Claude Code ne fusionne jamais.

`main` est protégée **par convention**, sans GitHub Pro : la protection de branche n'est pas disponible pour un dépôt privé sur un compte gratuit.
- Pas de push direct sur `main`.
- Une PR est fusionnée par le relecteur, jamais par son auteur.
- Un hook `.githooks/pre-push` bloque les pushs sur `main` en local (activation : `git config core.hooksPath .githooks`).

Limite connue : le hook n'empêche pas une fusion faite depuis l'interface GitHub. La PR #1 (phase 0) a été fusionnée avant relecture et est relue après coup.

### D-007 : Restitution en plan B (Proposé, à décider en phase 8)
Le dashboard métier reste **Power BI** si possible : **Power BI Desktop** (gratuit, Windows) ne dépend pas de Fabric. Proposition : publier les tables Gold et `ml_results` dans un schéma `gold` de Postgres (couche de service, quelques milliers de lignes), lu nativement par Power BI Desktop, et par Superset en secours. Variante : la Gold dans OneLake si le test (2) de D-003 fonctionne.

### D-006 : Emplacement du code Gold (Proposé, à valider avec A)
Le code des tables `gold_*` vit dans `analytics/` (B), et non dans `lakehouse/gold/`, pour que la propriété des dossiers reste simple : `lakehouse/` reste entièrement à A.


### D-008 : Catalogue versionné dans le dépôt, vérifié par des règles (Proposé par B, 15/12)
Sans Fabric (plan B), il n'y a pas de catalogue Purview. Le catalogue est un fichier YAML versionné (`governance/catalogue/catalogue.yaml`), d'où l'on génère une page Markdown avec le lignage (Mermaid). Des règles automatiques le vérifient (pas de PII après la Bronze, lignage complet, traitement RGPD et règle d'effacement déclarés), et le script d'effacement en déduit les tables à purger. Niveau « simplifié » prévu par la phase 9, à faire accepter par l'encadrant. Écarté : DataHub ou OpenMetadata (plusieurs Go de RAM, hors du budget du PC).
---

## C-01 : Services Docker (A → B)

| Champ | Valeur |
|---|---|
| Fournisseur → consommateur | A → B |
| Échéance | fin phase 1 (11 déc.) |
| Statut | **Proposé** par A (14/12), à valider par B |
| Emplacement de référence | `docker-compose.yml`, `.env.example` |

### Contenu proposé par A
| Service | Image et version | Port(s) hôte | Profil Compose | Variables d'environnement | Volume(s) |
|---|---|---|---|---|---|
| postgres (`wal_level=logical`) | postgres:16-alpine | 5432 | base, orchestration | `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB` | postgres |
| kafka (KRaft), kafka-init | apache/kafka:3.9.1 | 9092 (`kafka:19092` entre conteneurs) | base | | kafka |
| connect (Debezium) | quay.io/debezium/connect:3.0.8.Final | 8083 | base | | |
| minio, minio-init | cgr.dev/chainguard/minio (empreinte) | 9000, 9001 | lac, ml | `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD` | minio |
| spark | `infra/spark/` (Spark 3.5.3, Delta 3.2.1) | aucun | lac | `PSEUDONYME_SEL` | dépôt sur `/work` |
| mlflow | `infra/mlflow/` (MLflow 3.18.1) | 5000 | ml | | mlflow |
| airflow | apache/airflow:2.10.5-python3.11 | 8080 | orchestration | `AIRFLOW_ADMIN_PASSWORD`, `AIRFLOW_FERNET_KEY`, `AIRFLOW_SECRET_KEY` | `orchestration/dags`, `orchestration/plugins` |
| prometheus | prom/prometheus:v3.5.0 | 9090 | supervision | | prometheus |
| grafana | grafana/grafana:11.6.0 | 3000 | supervision | `GRAFANA_ADMIN_PASSWORD` | grafana |
| pushgateway | prom/pushgateway:v1.11.1 | 9091 | supervision, orchestration | | |
| statsd-exporter | prom/statsd-exporter:v0.28.0 | 9102 | supervision, orchestration | | |

- Buckets MinIO : `lake` (Delta : `s3a://lake/...`) et `mlflow`. Dans le conteneur Spark : `MLFLOW_TRACKING_URI=http://mlflow:5000`, `KAFKA_BOOTSTRAP_SERVERS=kafka:19092`.
- Les images officielles `minio/minio` ne sont plus publiées : image Chainguard figée par empreinte.
- Superset n'est pas encore déclaré (secours de Power BI, D-007).
- **Airflow lance Spark** (C-05) : l'image `infra/airflow/` ajoute le client Docker, le socket `/var/run/docker.sock` est monté, et les variables `SMARTGRID_EXEC_PREFIX` et `SMARTGRID_CMD_*` donnent les commandes `docker exec` vers le conteneur `spark`. Variable `DOCKER_GID` (0 sous Docker Desktop ; sous Linux, groupe `docker`). Le socket donne à Airflow le contrôle de Docker sur le PC : acceptable pour une démonstration locale, à signaler dans le rapport.
- **Pilote JDBC Postgres** (`postgresql-42.7.4.jar`) dans l'image Spark, avec `POSTGRES_USER`, `POSTGRES_PASSWORD` et `POSTGRES_DB` dans le service `spark` : URL `jdbc:postgresql://postgres:5432/<POSTGRES_DB>`, pilote `org.postgresql.Driver` (profil `base` démarré).

### Besoins exprimés par B
- **Airflow** (webserver + scheduler, en LocalExecutor pour économiser la RAM). `orchestration/dags/` est monté sur `/opt/airflow/dags` et `orchestration/plugins/` sur `/opt/airflow/plugins`. Profil proposé : `orchestration`.
- Le réseau Docker d'Airflow donne accès à Postgres, Kafka et au Pushgateway (voir C-06).
- **Prometheus Pushgateway**, ou un autre moyen de publier les métriques des jobs : voir C-06.
- **Plan B (actif depuis D-003)** : MinIO, Spark 3.5 + delta-spark 3.2 en conteneur Linux (driver ≤ 2g), avec accès à MinIO et à `analytics/` et `ml/` montés ; serveur MLflow (artefacts sur MinIO) ; Superset en secours de Power BI Desktop (D-007).
- Une **tzdata ≥ 2026c** dans la JVM de l'image Spark (le Maroc est en UTC+0 depuis le 20/09/2026), à vérifier avec le test du fuseau.
- Variables Fabric (si Fabric est débloqué) : identifiants du workspace et du Lakehouse, **valeurs dans `.env` uniquement**.

### Validation par B (15/12) : validé avec réserves
Les services demandés par B sont présents (Airflow en LocalExecutor, Pushgateway, statsd-exporter, Spark 3.5.3 + Delta 3.2.1 avec tzdata, MLflow 3.18.1, Postgres). Réserves, à lever avant la phase 7 :
1. **Airflow ne peut pas lancer Spark** : profils différents (`orchestration` contre `lac`), ni socket Docker ni Spark dans l'image Airflow. Proposition de B dans C-05 : monter `/var/run/docker.sock` dans `airflow`, installer le client Docker, et lancer les jobs par `docker exec -w /work <conteneur spark> python -m ...` ; démarrer `lac` avec `orchestration`.
2. **Airflow 2.10.5** n'est plus maintenu depuis avril 2026. B proposait Airflow 3.x. **Réponse de A (15/12), acceptée par B** : pas de migration avant le rendu du 20/12 (DAG et Compose à changer, cinq jours restants). On garde 2.10.5, B teste ses DAG dessus (ils restent compatibles 2.10), et le rapport signale qu'elle ne reçoit plus de correctifs de sécurité.
3. **Variables pour Airflow** à ajouter : `SMARTGRID_MODE`, `SMARTGRID_EXEC_PREFIX`, `SMARTGRID_CHEMIN_DELTA` (`s3a://lake/...`), `SMARTGRID_PUSHGATEWAY_URL=http://pushgateway:9091`.
4. **Pilote JDBC Postgres** (`org.postgresql:postgresql`) absent de l'image Spark : nécessaire pour exporter la Gold vers Postgres (lue par Power BI Desktop, D-007).
5. Delta est déjà dans le classpath de l'image : `analytics/spark.py` (B) ne doit plus télécharger le paquet Delta au démarrage. Correctif côté B.

### Historique
| Date | Changement | Auteur | Validé par |
|---|---|---|---|
| 2026-12-15 | Validé par B avec 5 réserves (lancement de Spark, version d'Airflow, variables, JDBC, Delta) | B | B |

---

## C-02 : Événements compteurs (A → B)

| Champ | Valeur |
|---|---|
| Fournisseur → consommateur | A → B |
| Échéance | fin phase 2 (12 déc.) |
| Statut | **Proposé** par A (11/12), à valider par B |
| Emplacement de référence | `ingestion/` (schéma JSON), `docs/data_dictionary.md` |

### Contenu proposé par A
- Topic `releve`, 3 partitions, rétention illimitée (`retention.ms = -1`) pour le rejeu Kappa ; clé = `compteur_id`.
- Valeur JSON, aucun champ nul : `compteur_id`, `mesure_ts`, `emission_ts`, `index_kwh`, `puissance_kw`, `tension_v` (types et unités : [data_dictionary.md](data_dictionary.md)).
- Un relevé par compteur toutes les 15 min, aligné sur :00, :15, :30, :45. `mesure_ts` = **début** du pas ; `puissance_kw` = puissance active **moyenne** ; `index_kwh` = index à la **fin** du pas.
- Le rattachement au poste passe par la table `compteur` (C-03), pas par l'événement.
- Anomalies : manquant 0,8 %, doublon 0,5 %, retard 0,5 %, index_incoherent 0,2 %, pic 0,1 %.

### Besoins exprimés par B (pour la Gold et le ML)
- `compteur_id` ; horodatage **de mesure** en UTC ; `index_kwh` (cumulatif) ; `puissance_kw` (active, moyenne ou instantanée : à préciser) ; `tension_v`.
- Le rattachement d'un compteur à un poste passe par la table compteurs (C-03) et non par l'événement. À confirmer.
- Une fréquence **fixe et alignée** (par exemple :00, :15, :30, :45), pour pouvoir sommer les puissances des compteurs d'un poste au même pas de temps.

### Validation par B (15/12) : validé
Conforme à H1, H2 et H3 de P-01 (noms, pas de 15 min aligné, `mesure_ts` = début du pas, `puissance_kw` moyenne). Points pris en compte par B :
- **Retards jusqu'à 48 h** : le DAG horaire retraite par défaut 3 h, ce qui ne suffit pas. B portera la fenêtre de retraitement de la Gold à **49 h** (écritures idempotentes par `replaceWhere`), ou ajoutera un retraitement quotidien.
- **Anomalie `pic`** : doit être neutralisée en Silver (C-04), sinon la Gold et le modèle voient de fausses surcharges.

### Historique
| Date | Changement | Auteur | Validé par |
|---|---|---|---|
| 2026-12-15 | Validé par B (retards de 48 h et pics à traiter) | B | B |

---

## C-03 : Tables Postgres CDC (A → B)

| Champ | Valeur |
|---|---|
| Fournisseur → consommateur | A → B |
| Échéance | fin phase 2 (12 déc.) |
| Statut | **Proposé** par A (11/12), à valider par B |
| Emplacement de référence | script SQL d'initialisation de Postgres, connecteur Debezium |

### Contenu proposé par A
Tables `poste`, `client`, `contrat`, `compteur`, `intervention` : colonnes, types, clés et champs personnels dans [data_dictionary.md](data_dictionary.md) ; définition SQL dans `ingestion/generator/base_postgres.py`. Topics Debezium : `smartgrid.public.<table>` (1 partition, rétention illimitée). Format publié par Debezium en JSON sans schéma : enveloppe `{before, after, source, op, ts_ms}` ; `op` ∈ `r` (instantané), `c`, `u`, `d`. `REPLICA IDENTITY FULL` sur les cinq tables : `before` est la ligne entière. Les dates sont des entiers (jours depuis 1970). Côté lac, une table `bronze_cdc_<table>` par topic ([data_dictionary.md](data_dictionary.md)).

### Besoins exprimés par B
- `client.type_client` ∈ {`residentiel`, `commercial`, `industriel`} (axe du cube).
- `poste` : `secteur` (axe du cube), **capacité nominale** (en kVA, avec le facteur de puissance supposé pour la convertir en kW, ou directement en kW), et coordonnées pour la carte Power BI.
- `compteur` : `poste_id` et `client_id` (via le contrat), dates de mise en service et de résiliation.
- `intervention` : poste ou compteur concerné, type, dates (pour expliquer des anomalies, en option pour le ML).

### Validation par B (15/12) : validé
Conforme à H4, H5 et H6 de P-01 : `type_client` ∈ {`residentiel`, `commercial`, `industriel`}, `poste.secteur`, `capacite_kva` (× 0,9 en kW), coordonnées, dates de mise en service et de résiliation. Demandes pour C-04 (Silver) :
- `capacite_kva` et les mesures en **double** (et non `DECIMAL`) dans Silver, comme les mocks de B, pour le ML (VectorAssembler).
- Préciser le traitement d'un contrat `suspendu` : B suppose que le compteur reste rattaché à son poste et que sa charge compte.
- `intervention` n'est pas utilisée par la Gold ni par le modèle pour l'instant.

### Historique
| Date | Changement | Auteur | Validé par |
|---|---|---|---|
| 2026-12-15 | Validé par B (types en double et contrat suspendu à préciser en C-04) | B | B |

---

## C-04 : Tables Silver (A → B)

| Champ | Valeur |
|---|---|
| Fournisseur → consommateur | A → B |
| Échéance | fin phase 4 (13 déc.) |
| Statut | **Proposé** par A (15/12), à valider par B (réponse aux hypothèses H1 à H6 de P-01) |
| Emplacement de référence | `lakehouse/silver/`, `quality/controles.py`, Data Docs Great Expectations |

### Contenu proposé par A
Tables Delta dans `s3a://lake/silver/<table>`, produites par `python -m lakehouse.silver.construire`.

| Table | Colonnes | Clé métier | Écriture |
|---|---|---|---|
| `silver_releve` | `compteur_id`, `mesure_ts` (UTC, début du pas), `index_kwh`, `puissance_kw`, `tension_v`, `est_impute` | (`compteur_id`, `mesure_ts`) | fenêtre `[--date-debut, --date-fin[` réécrite (`replaceWhere`), donc idempotente |
| `silver_compteur` | `compteur_id`, `poste_id`, `client_pseudo_id`, `date_mise_service`, `date_resiliation` | `compteur_id` | réécrite entièrement |
| `silver_client` | `client_pseudo_id`, `type_client` | `client_pseudo_id` | réécrite entièrement |
| `silver_poste` | `poste_id`, `poste_nom`, `secteur`, `capacite_kva`, `latitude`, `longitude`, `date_mise_service` | `poste_id` | réécrite entièrement |
| `silver_intervention` | `intervention_id`, `compteur_id`, `type_intervention`, `date_ouverture`, `date_cloture`, `statut` | `intervention_id` | réécrite entièrement |
| `silver_quarantaine_releve` | colonnes Bronze du relevé, `motif`, `ref_ts`, `quarantaine_ts` | (`_kafka_partition`, `_kafka_offset`) | fenêtre réécrite sur `ref_ts` |

- **Correspond aux hypothèses H1 à H6 de P-01** : mêmes noms et types que les mocks de B ; le contrat actif est dénormalisé dans `silver_compteur` (H4) ; `silver_client` ne contient aucune colonne identifiante (H5).
- **Règles de nettoyage des relevés** (détail et seuils dans `lakehouse/silver/releves.py`) : quarantaine des relevés illisibles ou hors plage (`compteur_invalide`, `champ_manquant`, `horodatage_non_aligne`, `emission_incoherente`, `puissance_hors_plage`, `tension_hors_plage`, `index_negatif`), des `doublon` (la première émission est gardée), des `index_decroissant` et des `pic_puissance` (puissance éloignée de l'énergie déduite des index : c'est le traitement de l'anomalie `pic`, sinon la Gold voit de fausses surcharges).
- **Imputation** : un trou d'au plus **4 pas consécutifs** (1 h) est comblé par interpolation linéaire de l'index et de la puissance, la tension reprenant la dernière valeur ; la ligne porte `est_impute = true`. Un trou plus long reste un trou. Les lignes mises en quarantaine deviennent des trous et sont donc comblées de la même façon.
- **Relevés en retard** : un relevé tardif remplace la valeur imputée dès que sa fenêtre est recalculée. En mode `incremental`, la fenêtre couvre les 3 derniers jours de Bronze (`--jours`) ; au-delà, seul `--mode replay` le voit.
- **Pseudonymisation** : `client_pseudo_id = HMAC-SHA256(PSEUDONYME_SEL, client_id)` en hexadécimal (64 caractères). Le sel est dans `.env`. À partir d'un `client_id` connu, on recalcule le pseudonyme et on retrouve ses compteurs dans `silver_compteur` puis ses relevés par `compteur_id` : c'est le chemin de l'effacement RGPD (phase 9).
- **Droit à l'effacement** (demandé par B) : Silver n'écrit jamais un client inscrit dans `silver_effacement_client` (`client_pseudo_id`, `demande_ts`, écrite par B), **à chaque calcul, y compris en `replay`**. Il disparaît de `silver_client`, ses compteurs de `silver_compteur` et `silver_intervention`, et ses relevés (et leur quarantaine) ne sont pas écrits pour la période de son contrat (`date_mise_service` à `date_resiliation` incluse). Le lien compteur → client est mémorisé dans `silver_effacement_compteur`, au cas où l'effacement retirerait aussi de Bronze les lignes qui permettent de le recalculer. Un client retiré de la liste réapparaît au calcul suivant. Limite : un relevé illisible n'est écarté que si son `compteur_id` est reconnu ; la quarantaine hors de la fenêtre recalculée reste à effacer par le script de B.
- **Droit à l'effacement en Bronze** (solution (a), 16/12) : à l'ingestion, donc aussi lors d'un rejeu, Bronze écarte les événements CDC `client` et `contrat` des clients de `silver_effacement_client` (même HMAC sur `client_id`) et les relevés de leurs compteurs (`silver_effacement_compteur`) pendant la période du contrat. Le vérificateur de Bronze n'attend pas ces messages. Tant que personne n'est effacé, Bronze reste la copie fidèle de Kafka. **Limite** : les messages restent en clair dans les topics Kafka (rétention illimitée) ; à écrire dans le rapport et le registre RGPD.
- **Énergie** : `silver_releve` ne contient pas d'`energie_kwh`. La puissance moyenne reste la mesure (H3) ; l'index sert au contrôle (point ouvert 6 de P-01).

### Garanties
- Aucune ligne n'est supprimée en silence : tout relevé écarté est dans `silver_quarantaine_releve` avec son motif.
- `silver_releve` : clé unique, aucune valeur nulle, `mesure_ts` alignée sur 15 min, index ≥ 0 et croissant par compteur, puissance de 0 à 500 kW, tension de 190 à 250 V (contrôlé par Great Expectations à chaque exécution ; code de retour 2 en cas d'échec).
- Rejeu : relancer la même fenêtre redonne exactement le même résultat.
- Sur le jeu du générateur (30/11, 400 compteurs) : les 192 doublons, les 77 index incohérents et 37 des 38 pics injectés sont écartés, sans aucun relevé normal écarté à tort.

### Hors contrat
- Les trous de plus d'une heure ne sont pas comblés : la Gold doit tolérer des pas absents.
- `est_impute` n'est pas une mesure : ne pas s'en servir pour évaluer le modèle sans le dire.
- Un relevé plus ancien que la fenêtre incrémentale n'est pris en compte qu'en `replay`.
- Les données personnelles restent dans Bronze (`bronze_cdc_client`, colonnes `avant` et `apres`) : l'effacement RGPD doit les traiter aussi.

### Besoins exprimés par B
- `silver_releve` dédoublonnée sur la clé métier, avec un indicateur de valeur imputée (`est_impute`) si l'on comble des manquants.
- `silver_client` contient `client_pseudo_id` et `type_client`, **sans** colonne directement identifiante.
- **Pour l'effacement RGPD (phase 9)** : un moyen de retrouver tous les compteurs et toutes les lignes d'un client à partir de son `client_pseudo_id`.

### Précisions demandées par B après la phase 9 (15/12)
- **Formule de pseudonymisation** : `client_pseudo_id = hmac.new(PSEUDONYME_SEL.encode(), client_id.encode(), hashlib.sha256).hexdigest()` (64 caractères hexadécimaux). Le script d'effacement de B recalcule le pseudonyme avec cette formule (`governance/rgpd/effacement.py`, fonction `pseudonymiser`). Une autre formule le rendrait inopérant.
- **Liste d'effacement** : Silver écarte tout `client_pseudo_id` présent dans `silver_effacement_client` (écrite par B), et les relevés de ses compteurs pendant la période de son contrat, **en temps normal comme lors d'un rejeu Kappa**. Sinon, le CDC ou le rejeu du topic `releve` (rétention illimitée) fait réapparaître le client. **Fait par A dans la PR #14.** Le script de B inscrit aussi les compteurs du client dans `silver_effacement_compteur` (`compteur_id`, `client_pseudo_id`, `date_mise_service`, `date_resiliation`), **avant** de supprimer quoi que ce soit : sans cela, une fois `bronze_cdc_contrat` purgée, Silver ne relie plus le compteur au client. Période : jour de résiliation inclus des deux côtés.
- **Chemins** : `s3a://lake/<couche>/<table>` (par exemple `s3a://lake/silver/silver_releve`), comme la Bronze (`s3a://lake/bronze/...`).
- **Quarantaine** : `silver_quarantaine_releve` doit contenir `compteur_id` et un horodatage, pour que l'effacement l'atteigne. **Satisfait** par la proposition de A (colonnes Bronze et `ref_ts`) ; l'effacement filtre sur `compteur_id` et `ref_ts`.
- Mesures et `capacite_kva` en `double` (voir la validation de C-03).

### Historique
| Date | Changement | Auteur | Validé par |
|---|---|---|---|
| 2026-12-15 | Proposition de A, implémentée et testée sur Bronze réel | A | à valider B |

---

## C-05 : Jobs appelables par Airflow (A → B)

| Champ | Valeur |
|---|---|
| Fournisseur → consommateur | A → B |
| Échéance | fin phase 7 (15 déc.) |
| Statut | **Figé** (16/12) |
| Emplacement de référence | scripts dans `ingestion/`, `quality/`, `lakehouse/` ; notebooks Fabric |

### Contenu attendu (à remplir par A), pour chaque job
| Job | Type (script, notebook Fabric, commande) | Appel exact | Arguments | Codes de retour | Durée typique | Idempotent ? |
|---|---|---|---|---|---|---|
| vérifier l'ingestion (`INGESTION_VERIFIER`) | module Python dans le conteneur `spark` | `python -m lakehouse.bronze.verifier` | `--date-debut`, `--date-fin` (acceptés, ignorés) | 0 Bronze fidèle à Kafka, 1 erreur technique, 2 écart | environ 1 min | oui (lecture seule) |
| Bronze (`BRONZE`) | idem | `python -m lakehouse.bronze.ingerer --mode une-fois` | `--date-debut`, `--date-fin` (acceptés, ignorés : Bronze suit les offsets Kafka) | 0, 1 | environ 40 s | oui (`MERGE` sur partition et offset) |
| contrôles Great Expectations (`QUALITE_SILVER`) | idem | `python -m quality.executer` | `--date-debut`, `--date-fin` (acceptés, ignorés : toutes les tables Silver) | 0, 1, 2 contrôle en échec | environ 1 min | oui (lecture seule) |
| Silver (`SILVER`) | idem | `python -m lakehouse.silver.construire --sans-controle` | `--date-debut`, `--date-fin` (`AAAA-MM-JJ hh:mm:ss`, UTC, fin exclue), `--mode {incremental,replay}` | 0, 1 | 2 à 3 min | oui (fenêtre réécrite) |
| rejeu Kappa (`REJEU`) | idem | `python -m scripts.kappa_replay --cible production` (sans `--cible production` : essai sans risque dans des tables jetables) | `--date-debut`, `--date-fin`, `--regle NOM=VALEUR` | 0 tables identiques ou écarts attendus, 1 erreur technique, 2 résultats différents sans correctif | 3 à 5 min | oui (Bronze n'insère que les lignes absentes, Silver réécrit sa fenêtre) |

Après un rejeu en production, la Gold se recalcule (DAG `rejeu_kappa` de B). Les commandes de `SMARTGRID_CMD_*` (une par job de A) sont déclarées dans le service `airflow` de `docker-compose.yml`, préfixées par `docker exec -w /work smartgrid-spark-1`. Les profils `base`, `lac` et `orchestration` doivent être démarrés ensemble. Une tâche Airflow qui reçoit le code 2 ne doit pas être relancée (le contrôle a vu un problème de données).

### Conventions proposées par B
- Codes de retour : `0` succès, `1` erreur technique, `2` contrôle qualité en échec (voir CLAUDE.md § 4.2).
- Arguments communs : `--date-debut`, `--date-fin` (ISO 8601, UTC) et `--mode {incremental,replay}`.
- **Plan B (actif)** : `spark-submit` (ou `docker exec <conteneur spark> python -m ...`) avec ces arguments. Si Fabric est débloqué : notebooks appelés par l'API REST Fabric, avec une cellule de paramètres portant les mêmes noms.

### Proposition détaillée de B (15/12), à valider par A
Mécanisme, déjà testé par B avec Airflow 3.4 et un conteneur Spark séparé :
- Chaque tâche Airflow lance `SMARTGRID_EXEC_PREFIX` + `python -m <module> <arguments>`, avec `SMARTGRID_EXEC_PREFIX="docker exec -w /work smartgrid-spark-1"` (nom réel du conteneur `spark` du Compose).
- Côté Compose (A) : socket `/var/run/docker.sock` monté dans `airflow`, client Docker dans l'image Airflow, profils `lac` et `orchestration` démarrés ensemble.
- Jobs de A : A renseigne une variable par job, sans modifier le code de B. Exemple : `SMARTGRID_CMD_BRONZE="docker exec -w /work smartgrid-spark-1 python -m lakehouse.bronze.ingerer"`. Airflow ajoute `--date-debut` et `--date-fin` (UTC, `AAAA-MM-JJ hh:mm:ss`). Jobs attendus : `INGESTION_VERIFIER`, `BRONZE`, `QUALITE_SILVER`, `SILVER`.
- Codes de retour : `2` (contrôle en échec) fait échouer la tâche **sans** nouvelle tentative ; `1` déclenche 2 nouvelles tentatives à 2 min d'intervalle.
- Alternative si A refuse le socket Docker (droits élevés pour Airflow) : installer Spark et Delta dans l'image Airflow et lancer les jobs dans le conteneur Airflow (préfixe vide). Plus lourd en RAM.

**Réponse de A (15/12)** : socket Docker accepté. C'est un compromis : un conteneur qui a le socket contrôle tout Docker sur le PC. Il est acceptable pour une démonstration locale dont tous les ports écoutent sur `127.0.0.1`, à condition de le noter dans le rapport. Le pilote JDBC Postgres et les variables `SMARTGRID_*` du service Airflow seront ajoutés par A après la phase 4. **Fait par A dans la PR #13** : voir la table des jobs ci-dessus.

### Historique
| Date | Changement | Auteur | Validé par |
|---|---|---|---|
| 2026-12-15 | Commandes des jobs de A (PR #13) | A | B |
| 2026-12-16 | Figé après le run réel `smartgrid_bout_en_bout` (7/7 en succès, voir phase 7) | B | à valider A (relecture de la PR) |

---

## C-06 : Métriques de supervision (B → A)

| Champ | Valeur |
|---|---|
| Fournisseur → consommateur | B → A (dashboards Grafana, alertes) |
| Échéance | fin phase 7 (15 déc.) |
| Statut | **Figé** (16/12) |
| Emplacement de référence | `orchestration/plugins/smartgrid/metriques.py` et `collecteur.py` |

### Mécanisme proposé
1. **État des jobs Airflow** : Airflow émet ses métriques natives en StatsD → `statsd-exporter` → Prometheus. C'est la configuration standard, sans code.
2. **Métriques métier** (fraîcheur, modèle) : une tâche `publier_metriques` en fin de DAG les pousse vers le **Prometheus Pushgateway**. C'est la méthode recommandée pour les jobs batch.
3. **Historique** : ~~table Delta `gold_ops_supervision`~~ abandonnée (16/12) : Prometheus garde l'historique.
4. **Variable** : `PUSHGATEWAY_URL` (ou `SMARTGRID_PUSHGATEWAY_URL`). Déclarée pour `spark` ; **à ajouter par A au service `airflow`** pour les métriques `smartgrid_job_*` des rappels de tâches.

➡️ **À demander à A (C-01)** : ajouter `pushgateway` et `statsd-exporter` au Compose (environ 30 Mo de RAM chacun) et les déclarer comme cibles de Prometheus.

### Métriques (préfixe `smartgrid_`)
Labels à faible cardinalité uniquement : **pas de `poste_id` ni de `client_id` en label**.

| Métrique | Type | Labels | Unité | Description |
|---|---|---|---|---|
| `smartgrid_job_last_status` | gauge | `dag_id`, `task_id` | 1 = succès, 0 = échec | État de la dernière exécution |
| `smartgrid_job_last_success_timestamp_seconds` | gauge | `dag_id`, `task_id` | epoch s | Fin du dernier succès |
| `smartgrid_job_duration_seconds` | gauge | `dag_id`, `task_id` | s | Durée de la dernière exécution |
| `smartgrid_table_max_event_timestamp_seconds` | gauge | `layer`, `table` | epoch s | Plus récent horodatage métier présent dans la table |
| `smartgrid_table_rows` | gauge | `layer`, `table` | lignes | Nombre de lignes (ou lignes ajoutées au dernier run) |
| `smartgrid_predictions_last_scoring_timestamp_seconds` | gauge | `model_name` | epoch s | Dernier scoring écrit dans `ml_results` |
| `smartgrid_predictions_horizon_end_timestamp_seconds` | gauge | `model_name` | epoch s | Fin de l'horizon couvert par les prédictions |
| `smartgrid_model_mae_kw` | gauge | `model_name`, `model_version`, `jeu` (`validation` ou `production`) | kW | Erreur absolue moyenne |
| `smartgrid_model_rmse_kw` | gauge | idem | kW | Racine de l'erreur quadratique moyenne |
| `smartgrid_model_overload_recall` | gauge | idem | 0 à 1 | Rappel sur les heures en surcharge |
| `smartgrid_model_overload_precision` | gauge | idem | 0 à 1 | Précision sur les heures en surcharge |
| `smartgrid_model_info` | gauge (= 1) | `model_name`, `model_version`, `run_id` | n/a | Version du modèle en service |
| `smartgrid_overload_predicted_postes` | gauge | `horizon` (`24h`) | postes | Nombre de postes prévus en surcharge |

### Fraîcheur et seuils d'alerte proposés (calculés en PromQL par A)
- Fraîcheur d'une table : `time() - smartgrid_table_max_event_timestamp_seconds`.
- Alerte Gold : fraîcheur > **2 × la période du DAG** (2 h si le DAG est horaire).
- Alerte prédictions : `time() - smartgrid_predictions_last_scoring_timestamp_seconds` > 2 h, **ou** fin d'horizon < now + 20 h.
- Alerte modèle : `smartgrid_model_mae_kw{jeu="production"}` supérieure de plus de 20 % à la valeur `validation` de la même version.
- Alerte job : `smartgrid_job_last_status == 0`.

### Historique
| Date | Changement | Auteur | Validé par |
|---|---|---|---|
| 2026-12-10 | Brouillon initial | B | n/a |
| 2026-12-16 | Implémenté et figé ; métriques vues dans le Pushgateway pendant le run réel ; `gold_ops_supervision` abandonnée | B | à valider A (relecture de la PR) |

---

## P-01 : Schéma Gold et cube analytique. BROUILLON à valider avec A

**Statut : Proposé, implémenté sur mocks** (phase 5, branche `feat/b-phase5-gold-cube`). Il dépend de C-02, C-03 et C-04. Toutes les tables sont au format Delta. Le code de référence est dans `analytics/gold/sql/` et `analytics/cube/`.

### Hypothèses sur les contrats de A (utilisées par les mocks, à confirmer en figeant C-02, C-03 et C-04)
| # | Hypothèse | Contrat |
|---|---|---|
| H1 | `silver_releve(compteur_id, mesure_ts, index_kwh, puissance_kw, tension_v, est_impute)`, avec la clé métier (`compteur_id`, `mesure_ts`) | C-04 |
| H2 | Pas fixe de 15 min, aligné sur :00, :15, :30 et :45 ; `mesure_ts` (UTC) = **début** du pas | C-02 |
| H3 | `puissance_kw` = puissance active **moyenne** sur le pas, donc énergie du pas = `puissance_kw × 0,25 h` | C-02 |
| H4 | `silver_compteur(compteur_id, poste_id, client_pseudo_id, date_mise_service, date_resiliation)` : le contrat actif est déjà dénormalisé | C-03, C-04 |
| H5 | `silver_client(client_pseudo_id, type_client)`, sans donnée personnelle ; `silver_poste(poste_id, poste_nom, secteur, capacite_kva, latitude, longitude, date_mise_service)` | C-03, C-04 |
| H6 | `capacite_kw = capacite_kva × 0,9` (facteur de puissance supposé, paramétrable) | C-03 |

### Réponse de A aux hypothèses (11/12)
| # | Réponse |
|---|---|
| H1 | Mêmes noms dans les événements. `est_impute` est ajouté par Silver. |
| H2 | Confirmée : 15 min alignées, `mesure_ts` = début du pas. |
| H3 | Confirmée. Une anomalie `pic` fausse volontairement `puissance_kw` : à traiter en Silver (C-04), sinon la Gold voit de courtes fausses surcharges sur tous les postes. |
| H4 | Silver dénormalisera `compteur` + `contrat` (un contrat par compteur) et pseudonymisera `client_id`. |
| H5 | Colonnes et valeurs fournies telles quelles par `poste` et `client`. |
| H6 | Confirmée : le générateur calibre les surcharges avec `capacite_kva × 0,9`. |

### Principes
- **Charge d'un poste** = somme des puissances de ses compteurs **au même pas de temps**, **puis** maximum sur l'heure. Le maximum d'une somme n'est pas la somme des maximums : on ne somme jamais des `puissance_max` de compteurs.
- **Taux de charge** = charge / capacité du poste. C'est un ratio **non additif** : il n'est jamais sommé ni moyenné.
- **Surcharge** (proposition) : un pas est en surcharge si le taux de charge est ≥ 100 % ; une heure est en surcharge si son taux maximal est ≥ 100 % ; l'alerte se déclenche à 90 %. Les seuils sont paramétrables (`--seuil-surcharge`, `--seuil-alerte`), à valider avec l'encadrant.
- **Tranches horaires** (proposition de type ONEE, à confirmer) : `creuse` 22 h–7 h, `pleine` 7 h–18 h, `pointe` 18 h–22 h, en **heure locale** `Africa/Casablanca`. ⚠️ Le Maroc est en **UTC+0 permanent depuis le 20/09/2026** (décret n° 2.26.530). La JVM doit embarquer une **tzdata ≥ 2026c** ; sinon, toutes les heures locales sont décalées d'une heure. `analytics.build` affiche un avertissement dans ce cas.
- Aucune donnée personnelle en Gold. Le seul niveau client est `gold_profil_conso_client`, indexé par `client_pseudo_id` : c'est la cible de la démo d'effacement RGPD.

### Dimensions
| Table | Grain | Colonnes |
|---|---|---|
| `gold_dim_poste` | 1 ligne par poste | `poste_id`, `poste_nom`, `secteur`, `capacite_kva`, `capacite_kw`, `latitude`, `longitude`, `date_mise_service` |
| `gold_dim_temps` | 1 ligne par heure UTC | `heure_ts` (UTC), `heure_locale`, `date` (locale), `heure` (locale), `tranche_horaire`, `jour_semaine` (1 = lundi), `est_weekend` (samedi, dimanche), `est_ferie` (fériés civils fixes ; les fêtes religieuses ne sont pas gérées), `mois`, `saison` |

`gold_dim_type_client` n'est pas créée : `type_client` (3 valeurs) est une colonne des faits. On la créera si Power BI en a besoin.

### Faits
| Table | Grain | Colonnes |
|---|---|---|
| `gold_fact_conso_horaire` | poste × type_client × heure | `date`, `energie_kwh`, `puissance_max_kw` (max de la somme synchrone du segment), `puissance_moy_kw`, `nb_compteurs_actifs`, `nb_releves`, `nb_releves_imputes`, `taux_completude_pct` (par rapport aux compteurs en service) |
| `gold_fact_charge_poste_horaire` | poste × heure | `date`, `energie_kwh`, `charge_max_kw`, `charge_moy_kw`, `capacite_kw`, `taux_charge_max_pct`, `taux_charge_moy_pct`, `est_surcharge`, `est_alerte`, `duree_surcharge_min` |
| `gold_fact_surcharge` | 1 ligne par épisode (pas consécutifs en surcharge) | `surcharge_id`, `poste_id`, `debut_ts`, `fin_ts`, `date` et `tranche_horaire` (du début), `duree_min`, `taux_charge_pic_pct`, `energie_excedentaire_kwh` |
| `gold_profil_conso_client` | client × jour_semaine × heure locale | `client_pseudo_id`, `type_client`, `conso_moy_kwh`, `puissance_max_kw`, `nb_heures_observees` (profil **effaçable**) |

### Cube : `gold_cube_charge`
- Axes : **secteur > poste** (hiérarchie) × **tranche_horaire** × **type_client**, par **date** locale.
- `GROUP BY date, ROLLUP(secteur, poste_id), CUBE(tranche_horaire, type_client)` donne **12 ensembles de regroupement par jour** (3 niveaux géographiques × 4). Un `CUBE` complet en donnerait 16, dont 4 redondants, puisqu'un poste appartient à un seul secteur.
- `niveau_id` (4 bits, 1 = axe agrégé, dans l'ordre secteur, poste, tranche, type) et `niveau_agregation` (par exemple `secteur x poste x tranche`, ou `total`) indiquent le niveau de chaque ligne.

| Mesure | Agrégation | Remarque |
|---|---|---|
| `energie_kwh` | SUM | additive ; le total du cube est égal au total des faits (contrôle `cube_total`) |
| `puissance_max_kw` | MAX | type agrégé : charge max (synchrone) d'un **poste** ; type détaillé : max d'un segment poste × type. Au-dessus du poste, c'est le pic du poste le plus chargé, et non la pointe simultanée du secteur |
| `taux_charge_max_pct` | MAX des taux horaires des postes | non additif ; NULL si `type_client` est détaillé (la capacité est celle du poste entier) |
| `nb_heures_surcharge`, `nb_heures_alerte` | SUM d'heures-poste | NULL si `type_client` est détaillé |
| `nb_surcharges` | COUNT d'épisodes commencés dans la cellule | NULL si `type_client` est détaillé |

`nb_compteurs_actifs` n'est **pas** dans le cube : ni SUM ni MAX ne donne un résultat juste au-dessus du grain. Il reste disponible dans `gold_fact_conso_horaire`.

Requêtes types (`analytics/cube/requetes_types.sql`) : top 10 des postes en pointe, énergie par secteur × type de client, surcharges par tranche, évolution journalière, détail des épisodes.

### Écriture et rejeu (Kappa)
Les faits et `gold_dim_temps` sont écrits en Delta avec `replaceWhere` sur la fenêtre `[--date-debut, --date-fin[` : rejouer une fenêtre est **idempotent**. `gold_dim_poste` est réécrite entièrement. Le cube est recalculé sur tout l'historique persisté.

### Points ouverts
1. Capacité en kVA ou en kW, et facteur de puissance (H6, C-03).
2. Seuils de surcharge et d'alerte (encadrant).
3. Tranches horaires (encadrant), et leur sens depuis le passage à UTC+0.
4. Pas des relevés, sens de `mesure_ts` et de `puissance_kw` (H2, H3, C-02).
5. Valeurs imputées par Silver : comptées dans les mesures, mais tracées par `nb_releves_imputes`.
6. Énergie calculée par `puissance × pas` ou par différence d'index : il vaudrait mieux que Silver fournisse `energie_kwh` à partir des index (à discuter pour C-04).
7. **tzdata de la JVM qui exécute la Gold** (image Spark du Compose en plan B, ou runtime Fabric) : vérifier qu'elle est ≥ 2026c avec `python -m analytics.verifier_fuseau` (risque R-11).
8. `gold_profil_conso_client` est recalculé sur la seule fenêtre traitée. Pour un profil sur tout l'historique, il faudra le recalculer à partir d'un fait client horaire (à décider en phase 9).
9. Un pas manquant coupe un épisode de surcharge, et un épisode à cheval sur deux fenêtres est coupé en deux.

### Historique
| Date | Changement | Auteur | Validé par |
|---|---|---|---|
| 2026-12-10 | Brouillon initial | B | n/a |
| 2026-12-10 | Implémentation sur mocks : hypothèses H1 à H6 ; ROLLUP + CUBE (12 ensembles) ; mesures du cube précisées ; `nb_compteurs_actifs` retiré du cube ; `gold_dim_type_client` non créée ; fuseau UTC+0 depuis le 20/09/2026 | B | n/a |

---

## P-02 : Table `ml_results`. PROPOSÉ (B, pour information de A)

Produite par `python -m ml.pipeline` (phase 6). Une ligne par poste, par heure prévue et par instant de scoring.

| Colonne | Type | Description |
|---|---|---|
| `poste_id` | string | Poste |
| `cible_ts` | timestamp (UTC) | Heure prévue (début de l'heure) |
| `scoring_ts` | timestamp (UTC) | Instant du scoring ; seules les heures `≤ cible_ts − 24 h` sont lues |
| `horizon_h` | int | De 1 à 24 (`cible_ts − scoring_ts` + 1 h) |
| `charge_prevue_kw` | double | Prévision de la charge maximale sur l'heure (`taux_charge_prevu_pct × capacite_kw / 100`) |
| `taux_charge_prevu_pct` | double | Taux de charge maximal prévu, en % de la capacité |
| `est_surcharge_prevue` | boolean | `taux_charge_prevu_pct ≥ seuil_decision_pct` |
| `seuil_decision_pct` | double | Seuil de décision du modèle (choisi par F2 sur la validation, entre 80 et 100 %) |
| `charge_reelle_kw` | double, nullable | Charge observée ; nulle tant que l'heure n'est pas passée |
| `taux_charge_reel_pct` | double, nullable | Taux observé ; surcharge réelle si `≥ 100` |
| `model_name`, `model_version`, `run_id` | string | Traçabilité MLflow (`model_version` = `non-enregistre` si le modèle n'a pas pu être enregistré) |

Clé : (`poste_id`, `cible_ts`, `scoring_ts`). Écriture Delta **idempotente par instant de scoring** (`replaceWhere scoring_ts IN (...)`) : rejouer un scoring remplace ses lignes, les autres instants sont conservés. L'option `--backtest-jours N` ajoute N scorings passés dont le réel est déjà connu, pour le tableau de bord « prévision contre réel ».

Hors contrat : le réel n'est pas mis à jour après coup sur les anciens scorings ; il faut rejoindre `gold_fact_charge_poste_horaire` sur (`poste_id`, `cible_ts` = `heure_ts`).

### Historique
| Date | Changement | Auteur | Validé par |
|---|---|---|---|
| 2026-12-10 | Brouillon initial | B | n/a |
| 2026-12-10 | Ajout de `seuil_decision_pct` et `taux_charge_reel_pct`, écriture idempotente par `scoring_ts`, backtest | B | à valider A |
