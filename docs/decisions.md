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
| D-001 à D-006 | Décisions d'architecture et d'organisation | binôme | 11 déc. | Proposé |
| C-01 | Services Docker | A → B | fin phase 1 (11 déc.) | À figer |
| C-02 | Événements compteurs | A → B | fin phase 2 (12 déc.) | À figer |
| C-03 | Tables Postgres (CDC) | A → B | fin phase 2 (12 déc.) | À figer |
| C-04 | Tables Silver | A → B | fin phase 4 (13 déc.) | À figer |
| C-05 | Jobs appelables par Airflow | A → B | fin phase 7 (15 déc.) | À figer |
| C-06 | Métriques de supervision | B → A | fin phase 7 (15 déc.) | **Proposé** (brouillon ci-dessous) |
| P-01 | Schéma Gold et cube | B (info A) | fin phase 5 (13 déc.) | **Proposé** (brouillon ci-dessous) |
| P-02 | Table `ml_results` | B (info A) | fin phase 6 (15 déc.) | **Proposé** (brouillon ci-dessous) |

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

### D-003 : Plateforme hybride, avec un plan B décidé à date fixe (Proposé)
Cible : Docker Compose en local + Fabric. **On décide le 11 déc. à 18 h** si l'on garde Fabric (essai activé, Eventstream et Lakehouse joignables, notebook Spark exécuté) ou si l'on bascule sur le plan B (MinIO + Delta + Spark + MLflow + Superset). Comme le délai est court, une bascule tardive n'est pas tenable.

### D-004 : Conventions de nommage (Proposé)
Celles de la section 4.1 de `CLAUDE.md`.

### D-005 : Organisation Git (Proposé)
Une branche par personne et par phase, des PR relues par l'autre membre, chacun commite sous sa propre identité, et Claude Code ne fusionne jamais.

`main` est protégée **par convention**, sans GitHub Pro : la protection de branche n'est pas disponible pour un dépôt privé sur un compte gratuit.
- Pas de push direct sur `main`.
- Une PR est fusionnée par le relecteur, jamais par son auteur.
- Un hook `.githooks/pre-push` bloque les pushs sur `main` en local (activation : `git config core.hooksPath .githooks`).

Limite connue : le hook n'empêche pas une fusion faite depuis l'interface GitHub. La PR #1 (phase 0) a été fusionnée avant relecture et est relue après coup.

### D-006 : Emplacement du code Gold (Proposé, à valider avec A)
Le code des tables `gold_*` vit dans `analytics/` (B), et non dans `lakehouse/gold/`, pour que la propriété des dossiers reste simple : `lakehouse/` reste entièrement à A.

---

## C-01 : Services Docker (A → B)

| Champ | Valeur |
|---|---|
| Fournisseur → consommateur | A → B |
| Échéance | fin phase 1 (11 déc.) |
| Statut | **À figer** |
| Emplacement de référence | `docker-compose.yml`, `.env.example` |

### Contenu attendu (à remplir par A)
| Service | Image et version | Port(s) hôte | Profil Compose | Variables d'environnement | Volume(s) |
|---|---|---|---|---|---|
| … | | | | | |

### Besoins exprimés par B
- **Airflow** (webserver + scheduler, en LocalExecutor pour économiser la RAM). `orchestration/dags/` est monté sur `/opt/airflow/dags` et `orchestration/plugins/` sur `/opt/airflow/plugins`. Profil proposé : `orchestration`.
- Le réseau Docker d'Airflow donne accès à Postgres, Kafka et au Pushgateway (voir C-06).
- **Prometheus Pushgateway**, ou un autre moyen de publier les métriques des jobs : voir C-06.
- **Plan B seulement** : MLflow (tracking + artefacts sur MinIO), Spark (driver ≤ 2g) et Superset.
- Variables pour Fabric : identifiant du workspace, du Lakehouse et du principal de service, **valeurs dans `.env` uniquement**.

### Historique
| Date | Changement | Auteur | Validé par |
|---|---|---|---|

---

## C-02 : Événements compteurs (A → B)

| Champ | Valeur |
|---|---|
| Fournisseur → consommateur | A → B |
| Échéance | fin phase 2 (12 déc.) |
| Statut | **À figer** |
| Emplacement de référence | `ingestion/` (schéma JSON), `docs/data_dictionary.md` |

### Contenu attendu (à remplir par A)
- Nom du topic, nombre de partitions, rétention (elle doit couvrir le rejeu Kappa).
- Clé du message : identifiant du compteur.
- Champs JSON : nom, type, unité, nullable, description.
- Fréquence des relevés (par exemple 15 min), horodatage de l'événement et horodatage d'émission (ils servent à repérer les relevés en retard).
- Anomalies injectées (liste et taux) : manquants, doublons, index négatifs, retards, pics.

### Besoins exprimés par B (pour la Gold et le ML)
- `compteur_id` ; horodatage **de mesure** en UTC ; `index_kwh` (cumulatif) ; `puissance_kw` (active, moyenne ou instantanée : à préciser) ; `tension_v`.
- Le rattachement d'un compteur à un poste passe par la table compteurs (C-03) et non par l'événement. À confirmer.
- Une fréquence **fixe et alignée** (par exemple :00, :15, :30, :45), pour pouvoir sommer les puissances des compteurs d'un poste au même pas de temps.

### Historique
| Date | Changement | Auteur | Validé par |
|---|---|---|---|

---

## C-03 : Tables Postgres CDC (A → B)

| Champ | Valeur |
|---|---|
| Fournisseur → consommateur | A → B |
| Échéance | fin phase 2 (12 déc.) |
| Statut | **À figer** |
| Emplacement de référence | script SQL d'initialisation de Postgres, connecteur Debezium |

### Contenu attendu (à remplir par A)
Pour chacune des tables `client`, `contrat`, `compteur`, `poste`, `intervention` : colonnes, types, clé primaire, clés étrangères et **champs personnels** (nom, adresse, téléphone, email, CIN fictive…), plus le topic Debezium correspondant.

### Besoins exprimés par B
- `client.type_client` ∈ {`residentiel`, `commercial`, `industriel`} (axe du cube).
- `poste` : `secteur` (axe du cube), **capacité nominale** (en kVA, avec le facteur de puissance supposé pour la convertir en kW, ou directement en kW), et coordonnées pour la carte Power BI.
- `compteur` : `poste_id` et `client_id` (via le contrat), dates de mise en service et de résiliation.
- `intervention` : poste ou compteur concerné, type, dates (pour expliquer des anomalies, en option pour le ML).

### Historique
| Date | Changement | Auteur | Validé par |
|---|---|---|---|

---

## C-04 : Tables Silver (A → B)

| Champ | Valeur |
|---|---|
| Fournisseur → consommateur | A → B |
| Échéance | fin phase 4 (13 déc.) |
| Statut | **À figer** |
| Emplacement de référence | `lakehouse/silver/`, Data Docs Great Expectations |

### Contenu attendu (à remplir par A)
Pour chaque table `silver_*` : colonnes et types, **clé métier** (par exemple `compteur_id` + `mesure_ts` pour les relevés), colonnes pseudonymisées, règles de nettoyage appliquées, mode d'écriture (append ou merge), partitionnement, et sort réservé aux relevés en retard (par exemple un MERGE dans la fenêtre de N jours).

### Besoins exprimés par B
- `silver_releve` dédoublonnée sur la clé métier, avec un indicateur de valeur imputée (`est_impute`) si l'on comble des manquants.
- `silver_client` contient `client_pseudo_id` et `type_client`, **sans** colonne directement identifiante.
- **Pour l'effacement RGPD (phase 9)** : un moyen de retrouver tous les compteurs et toutes les lignes d'un client à partir de son `client_pseudo_id`.

### Historique
| Date | Changement | Auteur | Validé par |
|---|---|---|---|

---

## C-05 : Jobs appelables par Airflow (A → B)

| Champ | Valeur |
|---|---|
| Fournisseur → consommateur | A → B |
| Échéance | fin phase 7 (15 déc.) |
| Statut | **À figer** |
| Emplacement de référence | scripts dans `ingestion/`, `quality/`, `lakehouse/` ; notebooks Fabric |

### Contenu attendu (à remplir par A), pour chaque job
| Job | Type (script, notebook Fabric, commande) | Appel exact | Arguments | Codes de retour | Durée typique | Idempotent ? |
|---|---|---|---|---|---|---|
| démarrer ou vérifier l'ingestion | | | | | | |
| Bronze | | | | | | |
| contrôles Great Expectations | | | | | | |
| Silver | | | | | | |
| rejeu Kappa (depuis un offset ou une date) | | | | | | |

### Conventions proposées par B
- Codes de retour : `0` succès, `1` erreur technique, `2` contrôle qualité en échec (voir CLAUDE.md § 4.2).
- Arguments communs : `--date-debut`, `--date-fin` (ISO 8601, UTC) et `--mode {incremental,replay}`.
- Notebooks Fabric : appelés par l'API REST Fabric (exécution à la demande d'un élément), avec une cellule de paramètres portant les mêmes noms. En plan B, `spark-submit` dans un conteneur.

### Historique
| Date | Changement | Auteur | Validé par |
|---|---|---|---|

---

## C-06 : Métriques de supervision (B → A). PROPOSITION à valider avec A

| Champ | Valeur |
|---|---|
| Fournisseur → consommateur | B → A (dashboards Grafana, alertes) |
| Échéance | fin phase 7 (15 déc.) |
| Statut | **Proposé** |
| Emplacement de référence | `orchestration/plugins/supervision/` (à créer en phase 7) |

### Mécanisme proposé
1. **État des jobs Airflow** : Airflow émet ses métriques natives en StatsD → `statsd-exporter` → Prometheus. C'est la configuration standard, sans code.
2. **Métriques métier** (fraîcheur, modèle) : une tâche `publier_metriques` en fin de DAG les pousse vers le **Prometheus Pushgateway**. C'est la méthode recommandée pour les jobs batch.
3. **Historique** : les mêmes valeurs sont ajoutées à une table Delta `gold_ops_supervision` pour Power BI et le rapport.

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

---

## P-01 : Schéma Gold et cube analytique. BROUILLON à valider avec A

**Statut : Proposé.** Il dépend de C-02, C-03 et C-04. Toutes les tables sont au format Delta, partitionnées par date quand le volume le justifie.

### Principes
- **Charge d'un poste** = somme des puissances de ses compteurs **au même pas de temps** (par exemple 15 min), **puis** maximum sur l'heure. Le maximum d'une somme n'est pas la somme des maximums : on ne somme jamais des `puissance_max` de compteurs.
- **Taux de charge** = charge / capacité du poste. C'est un ratio **non additif** : on le recalcule à chaque niveau d'agrégation au lieu de le sommer ou de le moyenner.
- **Surcharge** (proposition) : une heure est en surcharge si `taux_charge_max_pct ≥ 100`. Le seuil d'alerte est de 90 %. Les seuils sont paramétrables et à valider avec l'encadrant.
- **Tranches horaires** (proposition calquée sur un découpage tarifaire de type ONEE, à confirmer) : `creuse` 22 h–7 h, `pleine` 7 h–18 h, `pointe` 18 h–22 h. La tranche est calculée en heure locale (Africa/Casablanca).
- Aucune donnée personnelle en Gold. Le seul niveau client est `gold_profil_conso_client`, indexé par `client_pseudo_id` : c'est la cible de la démo d'effacement RGPD.

### Dimensions
| Table | Grain | Colonnes principales |
|---|---|---|
| `gold_dim_poste` | 1 ligne par poste | `poste_id`, `poste_nom`, `secteur`, `capacite_kva`, `capacite_kw`, `latitude`, `longitude`, `date_mise_service` |
| `gold_dim_temps` | 1 ligne par heure | `heure_ts` (UTC), `heure_locale`, `date`, `heure`, `tranche_horaire`, `jour_semaine`, `est_weekend`, `est_ferie`, `mois`, `saison` |
| `gold_dim_type_client` | 1 ligne par type | `type_client` (`residentiel`, `commercial`, `industriel`), `libelle` |

### Faits
| Table | Grain | Mesures |
|---|---|---|
| `gold_fact_conso_horaire` | poste × type_client × heure | `energie_kwh` (Σ), `puissance_max_kw` (max de la somme synchrone du segment), `puissance_moy_kw`, `nb_compteurs_actifs`, `nb_releves`, `taux_completude_pct` |
| `gold_fact_charge_poste_horaire` | poste × heure | `energie_kwh`, `charge_max_kw`, `charge_moy_kw`, `capacite_kw`, `taux_charge_max_pct`, `taux_charge_moy_pct`, `est_surcharge`, `est_alerte`, `duree_surcharge_min` |
| `gold_fact_surcharge` | 1 ligne par épisode de surcharge | `poste_id`, `debut_ts`, `fin_ts`, `duree_min`, `taux_charge_pic_pct`, `energie_excedentaire_kwh` |
| `gold_profil_conso_client` | client × jour_semaine × heure | `client_pseudo_id`, `type_client`, `conso_moy_kwh`, `puissance_max_kw` (profil de consommation, **effaçable**) |

### Cube : `gold_cube_charge`
- Axes : **poste × secteur × tranche_horaire × type_client** (+ `date` en axe de temps).
- Calcul en Spark SQL avec `GROUP BY date, CUBE(secteur, poste_id, tranche_horaire, type_client)` (ou `GROUPING SETS` pour élaguer les combinaisons inutiles, sachant que `poste_id` appartient à un seul secteur). La colonne `grouping_id()` indique le niveau d'agrégation.
- Mesures et règle d'agrégation :

| Mesure | Agrégation | Remarque |
|---|---|---|
| Énergie consommée `energie_kwh` | SUM | additive |
| Puissance max `puissance_max_kw` | MAX | semi-additive (n'a de sens qu'au grain où elle a été calculée) |
| Taux de charge du poste `taux_charge_max_pct` | recalculé (MAX sur les heures, au niveau du poste) | non additif ; NULL quand `type_client` est détaillé, car la capacité est celle du poste entier |
| Nombre d'heures en surcharge `nb_heures_surcharge` | SUM | additive |
| Nombre d'épisodes de surcharge `nb_surcharges` | COUNT | sur `gold_fact_surcharge` |
| Nombre de compteurs actifs `nb_compteurs_actifs` | MAX sur la période | semi-additif |

- Requêtes types livrées en phase 5 : top 10 des postes par taux de charge en pointe ; énergie par secteur × type de client ; heures de surcharge par tranche horaire ; évolution journalière.

### Points ouverts
1. Capacité en kVA ou en kW, et facteur de puissance supposé (C-03).
2. Seuils de surcharge et d'alerte (encadrant).
3. Tranches horaires (encadrant ou hypothèse documentée).
4. Pas de temps des relevés (C-02).
5. Traitement des valeurs imputées par Silver dans les mesures (les exclure ou les marquer).

### Historique
| Date | Changement | Auteur | Validé par |
|---|---|---|---|
| 2026-12-10 | Brouillon initial | B | n/a |

---

## P-02 : Table `ml_results`. BROUILLON (B, pour information de A)

| Colonne | Type | Description |
|---|---|---|
| `poste_id` | string | Poste |
| `cible_ts` | timestamp (UTC) | Heure prévue |
| `scoring_ts` | timestamp (UTC) | Moment du scoring |
| `horizon_h` | int | De 1 à 24 |
| `charge_prevue_kw` | double | Prévision de charge maximale sur l'heure |
| `taux_charge_prevu_pct` | double | `charge_prevue_kw / capacite_kw` |
| `est_surcharge_prevue` | boolean | `taux_charge_prevu_pct ≥ seuil` |
| `charge_reelle_kw` | double, nullable | Rempli a posteriori, pour comparer prévision et réel |
| `model_name`, `model_version`, `run_id` | string | Traçabilité MLflow |

Clé : (`poste_id`, `cible_ts`, `scoring_ts`). Écriture en append : on garde l'historique des prévisions pour évaluer le modèle en production.

### Historique
| Date | Changement | Auteur | Validé par |
|---|---|---|---|
| 2026-12-10 | Brouillon initial | B | n/a |
