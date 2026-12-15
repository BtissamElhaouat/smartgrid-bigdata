# Phase 5 : Gold et cube analytique Spark SQL

| Champ | Valeur |
|---|---|
| Responsable | B (Btissam) |
| Appui | A (Hamza) |
| Branche(s) | `feat/b-phase5-gold-cube` |
| Créneau prévu | S2–S3 (12–13 déc.), commencée le 10 déc. sur mocks (voir [planning.md](../planning.md)) |
| Statut | En cours : terminé sur mocks ; reste le branchement sur Silver (C-04) et l'écriture Delta dans le conteneur Spark (plan B, D-003) |

## 1. Objectif
Construire les tables `gold_*` et le cube Spark SQL secteur > poste × tranche horaire × type de client, d'abord sur des mocks conformes aux brouillons de contrats, puis sur les tables `silver_*` de A.

## 2. Entrées et contrats consommés
| Contrat | Statut au démarrage (10 déc.) | Remarque |
|---|---|---|
| C-02 Événements | À figer | **mocks** ; hypothèses H2 et H3 (P-01) |
| C-03 Postgres CDC | À figer | **mocks** ; hypothèses H4 à H6 |
| C-04 Silver | À figer | **mocks** jusqu'au 13 déc. ; hypothèses H1, H4, H5 |

Les mocks (`analytics/mocks/generer.py`) produisent des vues `silver_*` qui portent **le même nom que les vraies tables**. Pour passer à la vraie Silver, on remplace `--source mock` par `--source silver` : le code SQL ne change pas si C-04 confirme les hypothèses.

## 3. Livrables
- [x] `analytics/mocks/generer.py` : mocks déterministes (2 secteurs, 6 postes, 120 compteurs, 14 jours, pas de 15 min) avec des profils résidentiel, commercial et industriel. Le poste P001 est volontairement sous-dimensionné, pour qu'on observe des surcharges.
- [x] `analytics/gold/sql/` : `gold_dim_poste`, `gold_dim_temps`, `gold_fact_conso_horaire`, `gold_fact_charge_poste_horaire`, `gold_fact_surcharge`, `gold_profil_conso_client` (Spark SQL paramétré, réutilisable dans un notebook Fabric).
- [x] `analytics/cube/gold_cube_charge.sql` (`ROLLUP` + `CUBE`) et `analytics/cube/requetes_types.sql` (5 requêtes).
- [x] `analytics/build.py` : point d'entrée unique (construction, contrôles, écriture Delta ou affichage).
- [x] `analytics/gold/controles.py` : conservation de l'énergie (Silver → faits → cube), capacités, postes référencés. Un échec donne le code de retour 2.
- [x] `analytics/tests/` : 34 tests pytest.
- [ ] Branchement sur la vraie Silver (après le gel de C-04).
- [ ] Écriture Delta testée dans le conteneur Spark du Compose (plan B, D-003) ; `python -m analytics.verifier_fuseau` lancé dans ce conteneur (tzdata ≥ 2026c).
- [ ] P-01 validé avec A.

## 4. Comment lancer
Prérequis : **Java 17** et **Python 3.11** (comme le runtime Fabric 1.3).

```bash
# Windows (Git Bash), depuis un clone vierge
uv venv --python 3.11 .venv
uv pip install --python .venv/Scripts/python.exe -r analytics/requirements.txt
export JAVA_HOME="/c/Program Files/Microsoft/jdk-17.0.21.103-hotspot"   # adapter le chemin

# Gold + cube sur mocks, en mémoire, avec résultats des requêtes types (environ 1 min 30)
.venv/Scripts/python.exe -m analytics.build --source mock

# Sur la vraie Silver, écriture Delta : dans le conteneur Spark (plan B), pas sous Windows (voir ci-dessous)
python -m analytics.build --source silver --sortie delta \
    --date-debut "2026-12-01 00:00:00" --date-fin "2026-12-02 00:00:00"
```

Sous Linux ou macOS, remplacer `.venv/Scripts/python.exe` par `.venv/bin/python`.

Options : `--seuil-surcharge` (100), `--seuil-alerte` (90), `--facteur-puissance` (0.9), `--chemin-delta <dossier>` (sinon, tables du catalogue ou du Lakehouse), `--chemin-silver <dossier>` (Silver de A en Delta, par exemple `s3a://lake/silver` ; défaut : `SMARTGRID_CHEMIN_SILVER`), `--mock-jours`, `--mock-compteurs-par-poste`.

Codes de retour : `0` succès, `1` erreur technique, `2` contrôle de cohérence en échec.

**Limite sous Windows :** Spark calcule en mémoire, mais ne peut pas **écrire** de fichiers sans `winutils.exe`, un binaire tiers que nous n'installons pas. Les tests travaillent donc en mémoire, et l'écriture Delta se fait sur Fabric ou sous Linux.

## 5. Tests
| Test | Commande | Résultat attendu | Résultat obtenu |
|---|---|---|---|
| Suite complète | `python -m pytest analytics/tests` | tout passe | **34 réussis**, en local sur Windows et depuis un clone vierge (10 déc., environ 4 min) |
| Style | `ruff check analytics && ruff format --check analytics` | aucune remarque | OK (10 déc.) |
| Exécution sur mocks | `python -m analytics.build --source mock` | code 0, 5 contrôles OK | code 0 ; 257 825 kWh conservés de Silver au cube ; 10 épisodes de surcharge, tous sur P001 et tous en pointe ; cube de 1 960 lignes (clone vierge, 10 déc.) |

Ce que les tests vérifient :
- **Dimension temps** : une ligne par heure ; tranches calculées en heure locale ; jour de la semaine, week-end, férié, saison ; date locale ≠ date UTC ; la JVM connaît le passage à UTC+0.
- **Faits** (sur un jeu construit à la main) : la charge d'un poste est la somme synchrone (7 kW, et non 12) ; taux de charge, surcharge, alerte et durée ; épisodes de surcharge (îlots et trous) ; complétude avec un compteur muet ; fenêtre de calcul ; profil client sans donnée personnelle ; détection d'un relevé orphelin.
- **Cube** : 12 ensembles par jour ; pas de poste sans son secteur ; total égal aux faits ; mesures « poste » à NULL quand le type est détaillé ; puissance max du poste = charge synchrone ; surcharges du cube = surcharges des faits ; les 5 requêtes types renvoient des résultats.
- **Build** : code 0 sur les mocks, code 2 si un contrôle échoue.

## 6. Décisions et contrats produits
- **P-01 révisé** : hypothèses H1 à H6, `ROLLUP(secteur, poste_id), CUBE(tranche_horaire, type_client)`, sens précis de chaque mesure, `nb_compteurs_actifs` retiré du cube, écriture idempotente par `replaceWhere`.
- **Le Maroc est en UTC+0 depuis le 20/09/2026.** La Gold utilise le fuseau `Africa/Casablanca`, et non un décalage fixe, pour rester juste. Il faut une tzdata ≥ 2026c dans la JVM (nouveau risque R-11).

Voir [decisions.md](../decisions.md) (P-01) et [risques.md](../risques.md).

## 7. Ce que chacun doit savoir expliquer à l'oral
**Le responsable (B) :**
- Le modèle en étoile : deux dimensions (poste, temps) et quatre tables de faits, avec le grain de chacune.
- Pourquoi la charge d'un poste est la **somme synchrone** des compteurs, puis le maximum sur l'heure (exemple : 6 + 1 et 1 + 6 donnent 7 kW, et non 12).
- Les mesures additives (énergie), semi-additives (puissance max) et non additives (taux de charge), et comment le cube traite chacune.
- `ROLLUP` contre `CUBE` contre `GROUPING SETS` ; `GROUPING()` et `niveau_id` ; pourquoi 12 ensembles et pas 16.
- Les épisodes de surcharge par « îlots et trous » (numéro de pas − rang constant).
- L'idempotence de l'écriture (`replaceWhere`) et son lien avec le rejeu Kappa.
- L'heure locale : UTC en stockage, `Africa/Casablanca` pour les tranches, le passage à UTC+0 de 2026 et la dépendance à tzdata.

**L'autre membre (A), niveau « comprendre et résumer » :**
- À quelle question répond le cube, et comment lire `niveau_agregation`.
- La définition d'une surcharge (pas, heure, épisode) et ses seuils.
- Les hypothèses H1 à H6 que la Silver doit respecter, ou faire corriger.

## 8. Définition de « terminé »
- [x] La phase tourne depuis un clone vierge (sur mocks)
- [x] Les tests de la section 5 passent, et leur résultat est consigné
- [x] Le présent document est à jour
- [x] Les décisions sont consignées dans `docs/decisions.md` (P-01)
- [ ] La Gold tourne sur la vraie Silver (C-04 figé)
- [ ] L'écriture Delta est vérifiée dans le conteneur Spark (plan B)
- [ ] La PR est relue et approuvée par A
- [ ] La phase est validée par le binôme en réunion (date : )

## 9. Journal
| Date | Événement, problème ou décision |
|---|---|
| 2026-12-10 | Démarrage sur mocks, puisque C-02, C-03 et C-04 ne sont pas figés. Installation de Java 17 (winget) et d'un venv Python 3.11 (uv). |
| 2026-12-10 | Windows : Spark ne peut pas écrire sans `winutils.exe`, donc tests en mémoire et écriture Delta réservée à Fabric ou Linux. Sous Windows, les workers Python doivent pointer sur l'interpréteur du venv (`PYSPARK_PYTHON`). |
| 2026-12-10 | Piège des fuseaux : PySpark lit un `datetime` naïf dans le fuseau de la machine, et `collect()` renvoie l'heure dans ce même fuseau. Les mocks utilisent des datetimes UTC « aware », et les tests extraient heures et dates par Spark (`hour()`, `date_format()`). |
| 2026-12-10 | Découverte : la tzdata 2026f de la JVM place Africa/Casablanca en UTC+0 depuis le 20/09/2026 (décret n° 2.26.530, confirmé par la presse et par la liste tz de l'IANA). Mocks et tests corrigés ; avertissement ajouté dans `analytics.build`. |
