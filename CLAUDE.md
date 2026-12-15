# CLAUDE.md : compteurs électriques intelligents (projet BigData, EMSI 5e année)

> Fichier **partagé** par A (Hamza) et B (Btissam). Il ne change **que par pull request** relue par l'autre membre.
> Toute session Claude Code commence par lire ce fichier, puis [docs/decisions.md](docs/decisions.md).

## 1. Le projet en bref

**Sujet :** des compteurs électriques intelligents envoient des relevés. On veut **prévoir la charge à 24 h de chaque poste de distribution** et **détecter les surcharges**.

**Architecture :**
- **Kappa** : un seul chemin de données, le flux. Pour retraiter l'historique, on **rejoue** le journal Kafka ; il n'y a pas de couche batch séparée.
- **Médaillon** : Bronze (brut) → Silver (nettoyé, contrôlé, pseudonymisé) → Gold (agrégats métier et cube).
- **Plateforme : plan B local, actif depuis le 10/12** (`docs/decisions.md`, D-003). Spark est bloqué sur Fabric par le tenant EMSI (erreur AADSTS500014). Tout tourne en Docker Compose : Postgres, Kafka, Debezium, **MinIO + Delta Lake**, **Spark 3.5 + delta-spark** (conteneur Linux), MLflow, Airflow, Prometheus, Grafana. La restitution se fait avec Power BI Desktop, et Superset en secours (D-007).
- **Fabric reste une option** si l'admin EMSI débloque Spark avant le 14/12. Le code reste portable : Spark SQL paramétré, sans dépendance à Fabric.

```
Générateur ─► Kafka (relevés) ─┐
Postgres ─► Debezium (CDC) ─► Kafka ─┴─► Spark Structured Streaming ─► bronze_*  (A, Delta sur MinIO)
                                                                 │
                                   Great Expectations, quarantaine, pseudonymisation
                                                                 ▼
                                                             silver_*  (A)
                                                                 ▼
                                               gold_* + cube Spark SQL  (B)
                                                                 ▼
                                    features ─► modèle MLlib (MLflow) ─► ml_results  (B)
                                                                 ▼
                     Power BI Desktop (B) · Grafana/Prometheus (A) · Airflow orchestre tout (B)
```

## 2. Rôles

| Rôle | Membre | Périmètre |
|---|---|---|
| **A : données et plateforme** | Hamza | Docker Compose, workspace Fabric, générateur, Kafka, Debezium, Eventstream, Bronze, Silver, Great Expectations, quarantaine, pseudonymisation, Grafana/Prometheus, rejeu Kappa, README, pilotage du dépôt |
| **B : valeur, orchestration, gouvernance** | Btissam | Gold et cube Spark SQL, features, prévision MLlib, détection de surcharge, MLflow, scoring, DAG Airflow, dashboard Power BI, catalogue, rôles, RGPD |

La répartition détaillée par phase est dans [docs/planning.md](docs/planning.md).

## 3. Arborescence cible et propriété des dossiers

```
.
├── CLAUDE.md                  partagé : PR obligatoire
├── README.md                  A
├── Makefile                   A
├── docker-compose.yml         A   (+ docker-compose.*.yml, profils)
├── .env.example               A   (variables sans valeur secrète)
├── .gitignore                 partagé : PR obligatoire
├── .githooks/                 partagé : PR obligatoire (pre-push qui bloque les pushs sur main)
├── infra/                     A   configuration des services, scripts Fabric
├── ingestion/                 A   générateur, producteurs Kafka, Debezium, pont Eventstream
├── quality/                   A   suites Great Expectations, Data Docs
├── lakehouse/
│   ├── bronze/                A   jobs et notebooks Bronze
│   └── silver/                A   jobs et notebooks Silver, quarantaine, pseudonymisation
├── analytics/                 B   tables gold_*, cube Spark SQL, mocks conformes aux contrats
├── ml/                        B   features, entraînement, MLflow, scoring vers ml_results
├── orchestration/             B   DAG Airflow (bout en bout, rejeu), supervision
├── governance/                B   catalogue, rôles, registre RGPD, procédure d'effacement
├── monitoring/                A   Prometheus, Grafana
├── scripts/                   A   e2e.sh, script de démo, kappa_replay
└── docs/
    ├── fiche_proposition.md, decisions.md, planning.md, risques.md   partagés (B pilote)
    ├── phase_template.md
    ├── phases/phase_XX_*.md   chacun écrit le document de ses phases
    └── data_dictionary.md     A
```

**Règle stricte :** on ne modifie **jamais** un dossier qui n'est pas le sien. Si un changement y est nécessaire, on le décrit (fichier, diff proposé, raison) et son propriétaire l'intègre, ou on ouvre une PR qu'il doit approuver.

- Le code Gold vit dans `analytics/` et non dans `lakehouse/gold/` (point à valider, voir decisions.md D-006).
- Les services nécessaires à B (Airflow, Spark, MinIO, MLflow, Pushgateway) sont déclarés dans le Compose de A. B les demande via le contrat C-01.
- Les DAG de B sont montés dans le conteneur Airflow depuis `orchestration/dags/`.

## 4. Conventions

### 4.1 Nommage des données
- Tout en `snake_case`, sans accents, en français. Les noms de tables sont au singulier.
- **Bronze** : `bronze_<source>_<entite>`, par exemple `bronze_kafka_releve` ou `bronze_cdc_client`. C'est une copie fidèle de la source, enrichie de métadonnées d'ingestion (`_ingest_ts`, `_source`, `_kafka_offset`, `_kafka_partition`).
- **Silver** : `silver_<entite>` (`silver_releve`, `silver_client`, `silver_poste`…). La quarantaine s'appelle `silver_quarantaine_<entite>`.
- **Gold** : `gold_dim_<axe>`, `gold_fact_<sujet>`, `gold_cube_<sujet>`, par exemple `gold_fact_charge_poste_horaire`.
- **ML** : `ml_features_<grain>` et `ml_results`.
- **Colonnes** : identifiants `<entite>_id` ; horodatages `<nom>_ts` en **UTC** (affichage en Africa/Casablanca) ; dates `<nom>_date` ; l'unité est en suffixe (`_kwh`, `_kw`, `_kva`, `_v`, `_pct`, `_min`) ; booléens `est_<...>`.
- Colonnes pseudonymisées : `<entite>_pseudo_id`, produites par A (HMAC-SHA256 avec un sel stocké dans `.env`).

### 4.2 Style Python
- Python **3.11**, Spark **3.5**, delta-spark **3.2**, Java **17** (versions alignées sur le runtime Fabric 1.3, pour que le code reste portable).
- PEP 8, contrôlé par `ruff check` et `ruff format`. Annotations de type sur les fonctions publiques. Les docstrings peuvent être en français.
- Un script appelable expose une fonction `main()`, prend ses arguments via `argparse` et lit sa configuration dans les variables d'environnement. Aucun chemin ni identifiant n'est écrit en dur.
- **Codes de retour** : `0` succès, `1` erreur technique, `2` contrôle qualité ou métier en échec (Airflow sait ainsi distinguer les deux cas).
- Tests avec `pytest`, dans `<dossier>/tests/`. Les tests Spark utilisent une session locale `local[2]` et de petits jeux de données.
- Les jobs Spark sont des modules Python (`python -m <dossier>.<module>`) lancés dans le conteneur Spark. L'écriture Delta se fait **dans le conteneur Linux** : sous Windows, Spark ne peut pas écrire sans `winutils.exe`. Les tests locaux travaillent en mémoire.
- Les horodatages sont stockés en UTC ; l'heure locale utilise le fuseau `Africa/Casablanca` (jamais un décalage fixe : le Maroc est en UTC+0 depuis le 20/09/2026) et suppose une JVM avec une tzdata ≥ 2026c.

### 4.3 Secrets
- Les secrets vivent **uniquement** dans `.env`, qui n'est **jamais commité** (le `.gitignore` le bloque). `.env.example` liste les variables avec des valeurs factices.
- Pas de secret dans un notebook, un DAG, un log, une capture ou un document. Dans Fabric, on passe par les connexions du workspace ; dans Airflow, par les Connections et Variables alimentées depuis l'environnement.
- Si un secret est commité par erreur, on le **change immédiatement** : réécrire l'historique ne suffit pas.

### 4.4 Ressources (RAM limitée)
- Profils Docker Compose : rien de lourd ne démarre par défaut. Volumes de données modestes : par défaut, quelques dizaines de postes et quelques centaines de compteurs, sur quelques semaines d'historique.
- Spark local : `spark.driver.memory` ≤ 2g par défaut. La démo complète tourne sur le PC le plus puissant.

## 5. Git et identité des commits

- **Branches** : une par personne et par phase, `feat/a-phaseN-<sujet>` ou `feat/b-phaseN-<sujet>`. Les correctifs passent par `fix/<a|b>-<sujet>`.
- `main` est **protégée par convention** : le dépôt est privé sur un compte gratuit, donc GitHub ne bloque rien techniquement.
  - On ne pousse jamais directement sur `main`.
  - On fusionne uniquement par pull request, **relue et approuvée par l'autre membre**, et c'est le relecteur qui fusionne : l'auteur ne fusionne pas sa propre PR.
  - Garde-fou local : le hook `.githooks/pre-push` refuse tout push sur `main`. Chacun l'active une fois par clone avec `git config core.hooksPath .githooks`.
  - **Claude ne fusionne jamais.**
- **Identité** : chacun commite sous son propre nom et son propre email. Avant le premier commit d'une session, vérifier `git config user.name` et `git config user.email`. Un commit fait par Claude Code est fait sous l'identité de la personne qui utilise la session, **sans ajouter d'autre auteur ni de ligne `Co-Authored-By`**. L'historique git alimente la fiche de contribution individuelle.
- **Messages** : Conventional Commits en français, `type(portée): résumé à l'impératif`. Types : `feat`, `fix`, `docs`, `test`, `refactor`, `chore`. La portée est le dossier : `feat(analytics): ajouter la table gold_fact_charge_poste_horaire`.
- Commits petits et cohérents. Pas de fichier de données, de `.env` ni de sortie volumineuse dans git.

## 6. Protocole de phase (chaque session Claude Code le suit)

Une session Claude Code par phase. Dans l'ordre :

1. **Lire** `CLAUDE.md`, `docs/decisions.md`, puis le document de la phase (`docs/phases/phase_XX_*.md`) et ceux des phases dont elle dépend.
2. **Vérifier les contrats** consommés par la phase. Si l'un d'eux n'est pas « Figé » : s'arrêter et le signaler. On peut seulement travailler sur des **mocks conformes au brouillon du contrat**, en le notant dans le document de phase.
3. **Vérifier l'identité git** et que `git config core.hooksPath` vaut `.githooks`, puis se placer sur la branche `feat/<a|b>-phaseN-<sujet>` créée depuis `main` à jour.
4. **Planifier** : présenter un plan court (fichiers créés ou modifiés, tests, risques) avant d'écrire du code.
5. **Implémenter dans son périmètre seulement.** Un besoin dans le dossier de l'autre devient une proposition écrite, ou une PR qu'il doit approuver.
6. **Tester depuis un clone vierge** : `git clone` dans un dossier temporaire, copier `.env.example` vers `.env`, lancer les commandes de la section « Comment lancer » du document de phase et les tests. Consigner le résultat réel, y compris les échecs.
7. **Mettre à jour le document de phase** : livrables, comment lancer, tests, points d'oral, statut. Consigner dans `docs/decisions.md` tout contrat ou décision produit.
8. **Proposer la PR** : titre, description (objectif, contenu, comment tester, contrats touchés, points à relire). Ne pas fusionner.

**Définition de « terminé » :** la phase tourne depuis un clone vierge, son document de phase est à jour, les contrats sont consignés et le binôme l'a validée en réunion.

## 7. Règles pour Claude Code

- Rester dans le périmètre de la personne qui utilise la session (voir section 3). En cas de doute sur la propriété d'un fichier, demander.
- Ne jamais commiter de secret, de donnée réelle ou de donnée personnelle : toutes les données personnelles sont **fictives**.
- Ne pas développer sur un contrat qui n'est pas figé sans le dire explicitement.
- Choisir les options légères par défaut (profils Compose, petits volumes, `local[2]`).
- Ne pas fusionner, ne pas forcer le push (`--force`) sur une branche partagée, ne pas réécrire `main`.
- Écrire la documentation en français.
