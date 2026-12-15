# Matrice des rôles et des accès

**Principe : moindre privilège.** Chaque rôle n'accède qu'aux données dont il a besoin pour sa mission. Les droits sont donnés à des **rôles**, jamais directement à des personnes. Plan B local (D-003) : il n'y a pas de workspace Fabric, et les rôles s'appliquent aux services du Compose.

## Rôles métier

| Rôle | Qui (projet) | Mission |
|---|---|---|
| Ingénieur données | A (Hamza) | Ingestion, Bronze, Silver, qualité, plateforme |
| Analyste et data scientist | B (Btissam) | Gold, cube, modèle, scoring, tableaux de bord |
| Exploitant réseau | utilisateur final | Suivre la charge des postes et les surcharges prévues |
| Service client (DPO) | utilisateur final | Répondre aux demandes des personnes (accès, rectification, effacement) |
| Administrateur plateforme | A | Comptes, secrets, sauvegardes |

## Matrice rôles × données

L : lecture · E : écriture · — : aucun accès. La sensibilité des colonnes est donnée par le [catalogue](../catalogue/catalogue.md).

| Données | Sensibilité max. | Ingénieur données | Analyste | Exploitant réseau | Service client | Admin |
|---|---|---|---|---|---|---|
| Postgres `client` (identité) | 🔴 pii | L/E (application) | — | — | L, E sur les colonnes d'identité | — ¹ |
| Postgres `contrat`, `compteur`, `intervention` | 🔴 pii (`client_id`) | L/E | — | — | — | — ¹ |
| Kafka `releve`, topics CDC | 🔴 pii (CDC client) | L/E | — | — | — | — ¹ |
| Bronze `bronze_*` | 🔴 pii (CDC en clair) | L/E | — | — | — | — |
| Silver `silver_*` | 🟠 pseudonyme | L/E | L | — | — | — |
| Gold `gold_*` (sauf profil client) | 🟢 agrégat | L | L/E | — | — | — |
| Gold `gold_profil_conso_client` | 🟠 pseudonyme | — | L/E | — | — | — |
| `ml_results`, MLflow | 🟢 agrégat | L | L/E | — | — | — |
| Postgres `publication.*` (Power BI) | 🟢 agrégat, seuil k | — | L/E | L | — | — |
| Supervision (Grafana, Prometheus) | ⚙️ technique | L/E | L | L (tableaux) | — | L/E |

¹ L'administrateur gère les comptes et les sauvegardes, mais ne lit pas les données métier.

## Mise en œuvre par service

| Service | Mécanisme | État |
|---|---|---|
| **Postgres** | Rôles de groupe `sg_*` : [postgres_roles.sql](postgres_roles.sql), testé dans un vrai Postgres 16 (`pytest governance/tests`). Droits par colonne pour le service client. Power BI ne voit que le schéma `publication`. | ✅ script prêt, à appliquer par A |
| **MinIO (lac)** | Une politique par rôle, sur les préfixes du bucket `lake` : `bronze/` et `silver/` en écriture pour l'ingénieur données ; `silver/` en lecture et `gold/` en écriture pour l'analyste. | 📝 à créer par A (C-01) |
| **Airflow** | RBAC intégré : `Admin` (A), `Op` (B : déclencher et relancer les DAG), `Viewer` (exploitant). | 📝 comptes à créer par A |
| **MLflow** | La version libre n'a pas d'authentification : le service n'écoute que sur `127.0.0.1` (Compose de A). | ✅ |
| **Grafana** | `Admin` (A), `Viewer` (B et exploitant). | 📝 à créer par A |
| **Power BI Desktop** | Fichier local qui lit uniquement `publication.*` avec un compte membre de `sg_lecture_publication`. | phase 8 |

## Règles complémentaires
- **Pas de données personnelles en clair après la Bronze** : la règle est vérifiée automatiquement par `python -m governance.catalogue`.
- **Seuil k = 3** : un segment poste × type de client avec moins de 3 compteurs révèle la consommation d'un client. Les vues `publication` le masquent (phase 8).
- **Secrets** dans `.env` uniquement (CLAUDE.md § 4.3). Les comptes de connexion sont créés à partir de `.env`, jamais dans un script versionné.
- **Revue des accès** à chaque nouvelle table : l'ajouter au catalogue (sensibilité, traitement, effacement) avant de la publier.
