# Compteurs électriques intelligents (projet BigData, EMSI)

Prévision de charge à 24 h et détection de surcharge des postes de distribution. Architecture Kappa et médaillon, exécutée en local (plan B, `docs/decisions.md` D-003).

## Tout essayer d'un coup

Depuis un clone vierge, un seul script lance le parcours complet sur une pile neuve (Docker Desktop, Python 3.11, Git Bash sous Windows) : générateur, Kafka et Debezium, Bronze, Silver et contrôles de qualité, Gold et cube, prévision, rejeu Kappa et effacement d'un client.

```powershell
bash scripts/e2e.sh          # environ 25 minutes ; la pile neuve est supprimée à la fin
bash scripts/e2e.sh --demo   # même parcours, commenté, avec une pause entre les étapes (pour la soutenance)
```

Arrêter d'abord la pile de développement (`docker compose down`) : les ports sont les mêmes. Options : `--garder` (garde la pile et ses données), `--jours N` (jours de relevés publiés ; la prévision en exige 12).

## Démarrer (PowerShell, depuis la racine)

Prérequis : Docker Desktop, Python 3.11.

```powershell
py -3.11 -m venv .venv
.venv\Scripts\python -m pip install -r ingestion/requirements.txt
.venv\Scripts\python infra/preparer_env.py
docker compose --profile base up -d
```

## Profils

Rien ne démarre sans profil. Les profils se cumulent : `--profile base --profile lac`.

| Profil | Services | Adresses (PC hôte uniquement) |
|---|---|---|
| `base` | Postgres, Kafka, Debezium | `127.0.0.1:5432`, `127.0.0.1:9092`, http://localhost:8083 |
| `lac` | MinIO, Spark | http://localhost:9001 (console MinIO) |
| `ml` | MinIO, MLflow | http://localhost:5000 |
| `orchestration` | Postgres, Airflow, Pushgateway | http://localhost:8080 |
| `supervision` | Prometheus, Grafana, Pushgateway | http://localhost:9090, http://localhost:3000 |

Identifiants : dans `.env` (créé par `infra/preparer_env.py`, jamais commité). Utilisateur `admin` pour Grafana et Airflow.

Docker Desktop n'a pas toute la RAM du PC : ne lancez que les profils utiles.

## Spark

Les jobs tournent dans le conteneur, où le dépôt est monté sur `/work` :

```powershell
docker compose --profile lac exec spark python -m analytics.verifier_fuseau
```

## Ingestion vers Bronze

Avec les profils `base` et `lac` démarrés :

```powershell
.venv\Scripts\python -m ingestion.debezium.connecteur          # une fois : branche le CDC Postgres sur Kafka
.venv\Scripts\python -m ingestion.generator.generate_data reference --postgres
.venv\Scripts\python -m ingestion.generator.generate_data publier --date-debut 2026-11-30 --date-fin 2026-12-01
docker compose --profile lac exec spark python -m lakehouse.bronze.ingerer --mode une-fois
docker compose --profile lac exec spark python -m lakehouse.bronze.verifier
```

`--mode continu` garde l'ingestion en marche (lots de 10 s). Les six tables `bronze_*` sont dans `s3a://lake/bronze/` ; détail dans [docs/data_dictionary.md](docs/data_dictionary.md). Pour rejouer Kafka depuis le début sans doublon : `--checkpoint s3a://lake/_checkpoints/<nouveau_nom>`.

## Silver et qualité

Après l'ingestion vers Bronze :

```powershell
docker compose --profile lac exec spark python -m lakehouse.silver.construire --mode replay
```

Écrit `silver_*` et `silver_quarantaine_releve` dans `s3a://lake/silver/`, puis lance les contrôles Great Expectations (code de retour 2 s'ils échouent). Les pages Data Docs sont dans `data/qualite/gx/uncommitted/data_docs/local_site/index.html`. Règles et contrat : [docs/decisions.md](docs/decisions.md) (C-04).

## Airflow lance les jobs Spark

Avec les profils `base`, `lac` et `orchestration` démarrés, Airflow exécute les jobs de A par `docker exec` dans le conteneur `spark` (variables `SMARTGRID_CMD_*` du Compose, contrat C-05). Pour essayer un job à la main :

```powershell
docker compose --profile orchestration exec airflow sh -c '$SMARTGRID_CMD_SILVER --date-debut "2026-11-30 00:00:00" --date-fin "2026-12-01 00:00:00"'
```

Le socket Docker monté dans Airflow lui donne le contrôle de Docker : réservé à la démonstration locale.

## Supervision

Avec le profil `supervision` (et `orchestration` pour les métriques d'Airflow) : Grafana http://localhost:3000 charge le tableau « Supervision de la chaîne de données » ; Prometheus http://localhost:9090/alerts liste les 9 alertes. Les jobs Bronze et Silver y envoient leurs mesures par le Pushgateway. Détail : [docs/phases/phase_08_restitution.md](docs/phases/phase_08_restitution.md).

## Rejeu Kappa

```powershell
docker compose --profile lac exec spark python -m scripts.kappa_replay                       # essai sans risque, compare avant et après
docker compose --profile lac exec spark python -m scripts.kappa_replay --cible production    # reconstruit Bronze et Silver depuis Kafka
```

Voir [docs/phases/phase_10_rejeu_kappa.md](docs/phases/phase_10_rejeu_kappa.md).

## Vérifier la pile

Avec les profils `base`, `lac` et `ml` démarrés, et après au moins un envoi du générateur vers Kafka :

```powershell
docker compose --profile base --profile lac --profile ml exec spark python -m infra.verifier_stack
```

## Arrêter

```powershell
docker compose --profile base --profile lac --profile ml --profile orchestration --profile supervision down
```

Ajouter `-v` efface aussi les données des volumes.

## Données

Générateur : voir [ingestion/README.md](ingestion/README.md). Contrats d'interface : [docs/decisions.md](docs/decisions.md).
