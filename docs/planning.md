# Planning et jalons

> ⚠️ **Calendrier compressé.** Le cahier des charges interne prévoit 8 semaines relatives (S1 à S8). La phase 0 démarre le **jeudi 10 décembre 2026** et le rendu est le **dimanche 20 décembre 2026**, soit **11 jours**. Chaque « semaine » S1 à S8 devient donc un **créneau** de 1 à 2 jours. Date de rendu et date de soutenance : à confirmer avec l'encadrant.

## Calendrier

| Créneau | Dates | Phases | Jalon de fin de créneau | Contrats à figer |
|---|---|---|---|---|
| S1 | jeu. 10 → ven. 11 déc. | 0 (B pilote), 1 (A) | Sujet soumis à l'encadrant ; **go/no-go Fabric le 11 à 18 h** ; infrastructure locale démarrée | C-01 Services Docker |
| S2 | sam. 12 déc. | 2, 3 (A) · B : mocks et squelette Gold | Données générées ; flux et CDC en Bronze | C-02 Événements, C-03 Postgres CDC |
| S3 | dim. 13 déc. | 4 (A), 5 (B) | Silver contrôlé par Great Expectations ; premier cube Gold | C-04 Silver ; P-01 Gold |
| S4 | lun. 14 → mar. 15 déc. | 6, 7 (B) | Modèle suivi dans MLflow ; DAG Airflow de bout en bout | C-05 Jobs, C-06 Métriques ; P-02 ml_results |
| S5 | mer. 16 déc. | 8 (A et B), 9 (B) | Dashboard métier, Grafana, catalogue et RGPD | n/a |
| S6 | jeu. 17 déc. | 10 (A, appui B), 11 (tous) | Rejeu Kappa démontré ; démo répétée depuis un clone vierge | n/a |
| S7 | ven. 18 déc. | 12 (tous) | Rapport, diapositives, fiches de contribution | n/a |
| S8 | sam. 19 déc. | marge | Corrections, répétition de la soutenance | n/a |
| Rendu | dim. 20 déc. | n/a | Dépôt final | n/a |

## Parallélisme

Dès que C-02 (événements) est figé, le **12 déc.**, B développe la Gold, les features et le DAG sur des **mocks conformes aux brouillons** de C-02, C-03 et C-04, sans attendre la fin de Silver. Les mocks sont remplacés par les vraies tables Silver le 13 au soir.

| Jour | A (Hamza) | B (Btissam) |
|---|---|---|
| 10 | relecture de la phase 0, test Fabric | phase 0 (cadrage) |
| 11 | phase 1 : Compose, workspace Fabric | appui phase 1, squelette Airflow, mocks |
| 12 | phases 2 et 3 : générateur, Kafka, Debezium, Bronze | Gold sur mocks (phase 5) |
| 13 | phase 4 : Silver, Great Expectations | Gold branchée sur Silver ; features (phase 6) |
| 14–15 | appui ML, jobs appelables (C-05) | phases 6 et 7 : modèle, MLflow, DAG |
| 16 | Grafana (phase 8) | Power BI (phase 8), gouvernance et RGPD (phase 9) |
| 17 | rejeu Kappa (phase 10), e2e (phase 11) | DAG de rejeu, indicateurs, tests (phases 10 et 11) |
| 18 | rapport, diapositives | rapport, diapositives |
| 19 | répétition | répétition |

## Points de synchronisation

Le cahier des charges prévoit deux points de 30 minutes par semaine. Compte tenu du délai, on passe à **un point de 15 minutes par jour** (avancement, blocages, contrats à figer). Un blocage de plus de **4 heures** (au lieu de 24 h) est signalé tout de suite.

## Leviers de réduction du périmètre (à activer tôt si nécessaire)

1. Catalogue de métadonnées simplifié : un fichier YAML ou Markdown généré au lieu d'un outil de catalogue (accord de l'encadrant requis).
2. Plan B local si Fabric n'est pas opérationnel le 11 au soir.
3. Un seul modèle de prévision (GBTRegressor), sans comparaison étendue, avec une référence naïve.
4. Dashboard Power BI limité à 3 pages (charge, carte des surcharges, prévision et réel).
