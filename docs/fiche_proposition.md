# Fiche de proposition de projet

**Module :** Processus décisionnel BigData, EMSI Casablanca, 5e année
**Binôme :** Hamza (A : données et plateforme), Btissam (B : valeur, orchestration, gouvernance)
**Titre :** Compteurs électriques intelligents : prévision de charge et détection de surcharge des postes de distribution
**Date de rendu :** 20 décembre 2026
**Statut :** brouillon à valider par l'encadrant

---

## 1. Problématique

Un distributeur d'électricité exploite des postes de distribution (MT/BT), chacun ayant une capacité nominale. Quand la demande des clients rattachés à un poste dépasse cette capacité, le poste est en **surcharge** : il s'échauffe, vieillit plus vite, risque la coupure, et des interventions d'urgence coûteuses deviennent nécessaires.

Les compteurs intelligents produisent un relevé toutes les quelques minutes, ce qui permet d'observer la charge réelle de chaque poste. Il faut toutefois traiter ce flux en continu, le fiabiliser (relevés manquants, dupliqués, aberrants ou en retard) et le relier au référentiel clients et postes, sans exposer de données personnelles.

**Question métier :** *quels postes risquent d'être en surcharge dans les prochaines 24 heures, et comment la charge se répartit-elle selon le secteur, la tranche horaire et le type de client ?*

## 2. Objectifs

| # | Objectif | Indicateur de réussite |
|---|---|---|
| O1 | Ingérer en continu les relevés et le référentiel (CDC) | Relevés et changements Postgres visibles en Bronze en quelques minutes |
| O2 | Fiabiliser les données | Contrôles Great Expectations passés ; anomalies isolées en quarantaine |
| O3 | Analyser la charge selon plusieurs axes | Cube Spark SQL poste × secteur × tranche horaire × type de client |
| O4 | Prévoir la charge à 24 h par poste | MAE et RMSE meilleures qu'une référence naïve (même heure la veille) |
| O5 | Détecter les surcharges à venir | Rappel sur les heures en surcharge, avec une précision acceptable |
| O6 | Automatiser et superviser | DAG Airflow de bout en bout ; fraîcheur et métriques visibles dans Grafana |
| O7 | Restituer aux métiers | Dashboard Power BI : charge, carte des surcharges, prévision et réel |
| O8 | Respecter le RGPD | Pseudonymisation, registre des traitements, effacement d'un client démontré |
| O9 | Démontrer la propriété Kappa | Rejeu du journal qui reconstruit Silver et Gold à l'identique |

## 3. Architecture : Kappa, médaillon, hybride

```mermaid
flowchart LR
  subgraph Local["Docker Compose (local)"]
    GEN[Générateur Python] --> K[(Kafka)]
    PG[(Postgres clients/postes)] --> DBZ[Debezium CDC] --> K
    AF[Airflow]
    PROM[Prometheus] --> GRAF[Grafana]
  end
  subgraph Fabric["Microsoft Fabric"]
    ES[Eventstream] --> BR[(bronze_*)]
    BR --> SI[(silver_*)]
    SI --> GO[(gold_* + cube)]
    GO --> ML[MLlib + MLflow] --> MR[(ml_results)]
    GO --> PBI[Power BI]
    MR --> PBI
  end
  K -->|pont| ES
  AF -. orchestre .-> Fabric
  AF -. métriques .-> PROM
```

### Pourquoi Kappa plutôt que Lambda
- **Un seul code** pour le temps réel et le retraitement : avec Lambda, il faudrait écrire et maintenir deux fois la même logique (batch et flux), ce qui n'est pas tenable à deux en quelques jours.
- **Le retraitement, c'est le rejeu** : on rejoue le journal Kafka (rétention adaptée) pour reconstruire Silver et Gold après un correctif. C'est la démonstration de la phase 10.
- **Cohérent avec les données** : les relevés de compteurs sont par nature un flux d'événements horodatés, et le CDC transforme aussi le référentiel en flux.
- **Limite assumée** : le rejeu complet coûte cher sur de gros volumes. On s'en sort avec une rétention bornée, des écritures idempotentes (MERGE sur clé métier) et le time travel Delta.

### Pourquoi le médaillon
Il sépare clairement la donnée brute auditable (Bronze), la donnée fiable et pseudonymisée (Silver) et la donnée prête pour le métier (Gold). Chaque couche a un propriétaire et un contrat.

### Pourquoi l'hybride
La partie locale (Kafka, Debezium, Postgres, Airflow) est gratuite et maîtrisée. Fabric apporte le Lakehouse Delta managé, Spark, MLflow et Power BI intégrés. **Plan B** : stack 100 % locale (MinIO, Delta Lake, Spark, MLflow, Superset). **Mise à jour du 10/12 : plan B activé.** Sur l'essai Fabric, les éléments se créent (espace de travail, Lakehouse, notebook, Eventstream), mais Spark est bloqué par le tenant EMSI (AADSTS500014). Voir decisions.md, D-003.

## 4. Technologies

| Besoin | Cible (Fabric) | Plan B (local) |
|---|---|---|
| Simulation | Générateur Python, Postgres | idem |
| Flux et CDC | Kafka, Debezium, pont vers Eventstream | Kafka, Debezium, Spark Structured Streaming |
| Stockage | Lakehouse Fabric (Delta) | MinIO + Delta Lake |
| Traitement | Notebooks Spark Fabric | Spark en conteneur |
| Qualité | Great Expectations | idem |
| ML | Spark MLlib + MLflow (Fabric) | Spark MLlib + serveur MLflow |
| Orchestration | Airflow (local) appelant l'API Fabric | Airflow |
| Restitution | Power BI (Direct Lake) | Superset |
| Supervision | Prometheus, Grafana | idem |
| Gouvernance | Catalogue de métadonnées (simplifié si l'encadrant l'accepte), registre RGPD | idem |

## 5. Livrables

- Dépôt Git : `docker-compose`, générateur, connecteurs, notebooks et jobs, DAG, tests, README.
- Tables `bronze_*`, `silver_*`, `gold_*`, `ml_results` ; Data Docs Great Expectations.
- Cube Spark SQL et requêtes types.
- Modèle de prévision enregistré dans MLflow, avec ses métriques.
- DAG Airflow de bout en bout et DAG de rejeu Kappa.
- Dashboard métier Power BI et dashboards Grafana.
- Catalogue de métadonnées, matrice des rôles, registre RGPD, démo d'effacement d'un client.
- Rapport, diapositives (10 à 15) et une fiche de contribution individuelle par membre.

## 6. Périmètre

**Dans le périmètre :** données entièrement simulées, avec des données personnelles fictives ; quelques dizaines de postes et quelques centaines de compteurs ; prévision horaire à 24 h.
**Hors périmètre :** données réelles, temps réel au sens strict (moins d'une seconde), haute disponibilité, mise en production.

## 7. Risques principaux

Le détail est dans [risques.md](risques.md). Les plus critiques : le délai très court (11 jours), la disponibilité de Fabric, la RAM des laptops et la dépendance entre les rôles (contrats d'interface).
