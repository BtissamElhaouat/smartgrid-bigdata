# Phase 8 : Restitution : dashboard métier et monitoring

> Prérempli à partir de [phase_template.md](../phase_template.md) pendant la phase 0. Le responsable de la phase le complète et le tient à jour.

| Champ | Valeur |
|---|---|
| Responsable | A (Hamza) pour Grafana, B (Btissam) pour le dashboard |
| Appui | Relecture croisée |
| Branche(s) | `feat/b-phase8-dashboard, feat/a-phase8-grafana` |
| Créneau prévu | S5 (16 déc.) (voir [planning.md](../planning.md)) |
| Statut | Grafana fait (A) ; données Power BI publiées et guide écrit (B, 16/12) ; reste à poser les visuels dans Power BI Desktop |

## 1. Objectif
Dashboard métier Power BI (charge par poste, carte des surcharges, prévision et réel) et dashboards Grafana de supervision.

## 2. Entrées et contrats consommés
| Contrat | Statut au démarrage | Remarque (mocks ?) |
|---|---|---|
| P-01 Gold | Proposé, construit sur la vraie Silver (16/12) | données réelles, pas de mock |
| P-02 ml_results | Proposé, écrit par le scoring réel (16/12) | données réelles |
| C-06 Métriques | à vérifier au démarrage |  |

## 3. Livrables
- [x] Données publiées pour Power BI (B) : `python -m analytics.publier` copie la Gold et `ml_results` dans le schéma Postgres `gold` et crée 6 vues dans `publication` (aucune donnée client, seuil k = 3)
- [x] Guide du rapport (B) : connexion, modèle, mesures DAX, 4 pages : [analytics/powerbi/README.md](../../analytics/powerbi/README.md)
- [ ] Rapport Power BI (`.pbix`) et captures dans `docs/captures/` (B, à poser dans Power BI Desktop)
- [x] Dashboard Grafana « Supervision de la chaîne de données » (A), alertes Prometheus (A) : voir la section Grafana ci-dessous
- [ ] Rapport Power BI : à faire par B

## 4. Comment lancer
Depuis un clone vierge :
```bash
docker compose --profile base --profile lac up -d
# Gold et ml_results construits (phases 5 et 6), puis :
docker compose exec spark python -m analytics.publier
```
Puis Power BI Desktop → PostgreSQL, serveur `localhost`, vues `publication.*` : voir [analytics/powerbi/README.md](../../analytics/powerbi/README.md).

## 5. Tests
| Test | Commande | Résultat attendu | Résultat obtenu (date) |
|---|---|---|---|
| Cohérence des chiffres | `python -m analytics.publier` (contrôle intégré) | énergie publiée = énergie Gold | **OK** : 574 184,614 kWh des deux côtés, code 0 (16/12) |
| Rejouable | publier deux fois | même résultat, vues toujours valides (TRUNCATE au lieu de DROP) | OK (16/12) |
| Seuil k | `SELECT type_client, count(*), sum(est_masque::int) FROM publication.conso_type_client GROUP BY 1` | segments de moins de 3 compteurs masqués | OK : 0 résidentiel, 4 872 commerciaux et 6 960 industriels masqués sur 36 192 (16/12) |
| Pas de donnée client | `pytest analytics/tests/test_publier.py` | aucune vue ni table au niveau client | 4 réussis (16/12) |

### Grafana et alertes (A)

Avec le profil `supervision` (et `orchestration` pour Airflow) démarré, Grafana charge tout seul le dossier **Smartgrid** : http://localhost:3000 (utilisateur `admin`, mot de passe `GRAFANA_ADMIN_PASSWORD` dans `.env`).

- **Chaîne de données (jobs de A)** : écart Bronze / Kafka, délai depuis le dernier lot Bronze et depuis le dernier calcul Silver, taux de rejet, relevés imputés, contrôles Great Expectations, rejets par motif, lignes par table. Les jobs poussent leurs mesures au Pushgateway (`lakehouse/metriques.py`, `PUSHGATEWAY_URL`) ; sans Pushgateway, ils continuent.
- **Orchestration et modèle (B, contrat C-06)** : jobs en échec, alertes actives, erreur du modèle, postes prévus en surcharge, fraîcheur des tables. Ces panneaux restent vides tant que les DAG de B ne publient pas leurs métriques.
- **Airflow** : battement du planificateur, tâches en cours (StatsD).
- **Alertes** (`monitoring/prometheus/alerts.yml`, 9 règles, visibles sur http://localhost:9090/alerts) : seuils de C-06 (Gold ou scoring périmés de plus de 2 h, horizon des prédictions sous 20 h, erreur du modèle en production supérieure de 20 % à la validation, job en échec) et règles de A (Bronze différent de Kafka, aucun lot depuis 30 min, rejets au-dessus de 5 %, contrôle qualité en échec, Silver non recalculé depuis 6 h).
- Le fichier du tableau de bord est généré par `scripts/generer_dashboard_grafana.py`.

Tests (15/12) : les 20 requêtes du tableau passent sans erreur dans Prometheus, dont 14 renvoient des données (les 6 vides sont les métriques de B et un compteur Bronze avant le premier lot) ; les 9 règles d'alerte sont valides (`promtool`) et chargées ; le tableau est bien chargé par Grafana (API). Pas vérifié à l'œil : je n'ai pas ouvert l'interface. 6 tests de structure (`monitoring/tests`) et 4 tests des métriques réussis.

## 6. Décisions et contrats produits
n/a Voir [decisions.md](../decisions.md).

## 7. Ce que chacun doit savoir expliquer à l'oral
**Le responsable :**
- B : choix des visuels et des mesures DAX ; lecture de la carte des surcharges ; pourquoi Power BI ne lit que `publication` et pourquoi un tiers des segments commerciaux et industriels est masqué (seuil k)
- A : panneaux Grafana et alertes

**L'autre membre (niveau « comprendre et résumer ») :**
- Lire le dashboard de l'autre

## 8. Définition de « terminé »
- [ ] La phase tourne depuis un clone vierge (commandes de la section 4)
- [ ] Les tests de la section 5 passent, et leur résultat est consigné
- [ ] Le présent document est à jour
- [ ] Les contrats sont consignés dans `docs/decisions.md`
- [ ] La PR est relue et approuvée par l'autre membre
- [ ] La phase est validée par le binôme en réunion (date : )

## 9. Journal
| Date | Événement, problème ou décision |
|---|---|
