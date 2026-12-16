# Phase 6 : Machine Learning : prévision de charge et surcharge

| Champ | Valeur |
|---|---|
| Responsable | B (Btissam) |
| Appui | A (Hamza) |
| Branche(s) | `feat/b-phase6-ml` |
| Créneau prévu | S4 (14–15 déc.), avancé au 10 déc. (voir [planning.md](../planning.md)) |
| Statut | **Terminé** : entraîné et scoré sur la vraie Gold (Silver de A), PR #5, #21 et #22 fusionnées ; reste la validation en réunion |

## 1. Objectif
Prévoir la charge horaire à 24 h de chaque poste (Spark MLlib), en déduire les surcharges prévues, suivre les runs dans MLflow, enregistrer le modèle et écrire le scoring dans `ml_results`.

## 2. Entrées et contrats consommés
| Contrat | Statut au démarrage | Remarque (mocks ?) |
|---|---|---|
| P-01 Gold | Proposé, implémenté sur mocks (phase 5) | Démarré sur les mocks d'`analytics/` (brouillons C-02 à C-04) ; **depuis le 16/12, la vraie Gold** construite sur la Silver de A |
| P-02 ml_results | Brouillon | Révisé dans cette phase (voir section 6) |
| C-01 Plateforme | Plan B local (PR #4, ouverte) | Au départ, image Linux temporaire de B (`ml/docker/Dockerfile`) ; depuis le 16/12, conteneur `spark` et MLflow du Compose de A |

## 3. Livrables
- [x] Features (`ml/features.py`) : retards 24, 48, 72 et 168 h ; moyennes et maxima glissants sur 24 h et 7 jours terminés à t − 24 h ; moyenne de la même heure sur 7 jours ; heure, jour, week-end, férié (heure locale) ; capacité et mix de clientèle. Le retard de 1 h prévu au cadrage est **abandonné** : il ferait fuiter l'information pour un horizon de 24 h.
- [x] Entraînement (`ml/entrainement.py`) : référence naïve (retard de 24 h) et `GBTRegressor`, découpage temporel entraînement, validation et test, seuil de décision choisi sur la validation.
- [x] Suivi MLflow (`ml/suivi.py`) : paramètres, métriques du modèle et de la référence, importances, modèle enregistré, alias `champion` si le modèle bat la référence.
- [x] Scoring (`ml/scoring.py`, `ml/pipeline.py`) : 24 lignes par poste et par instant de scoring, backtest, écriture Delta idempotente de `ml_results`.
- [x] Tests (`ml/tests/`, 19 tests).
- [x] Image Linux temporaire (`ml/docker/Dockerfile`) pour l'enregistrement du modèle et l'écriture Delta, impossibles sous Windows sans `winutils.exe`.

## 4. Comment lancer
Depuis un clone vierge (Python 3.11, Java 17) :
```bash
uv venv --python 3.11 .venv && source .venv/Scripts/activate   # Linux : .venv/bin/activate
uv pip install -r ml/requirements.txt
pytest ml/tests                                     # 19 tests
python -m ml.pipeline --source mock --backtest-jours 3
```
Sous Linux (conteneur temporaire de B), avec enregistrement du modèle et écriture Delta :
```bash
docker build -t smartgrid-b-dev -f ml/docker/Dockerfile ml
# connexion lente : ajouter --build-context wheels=<dossier contenant pyspark-3.5.3-py2.py3-none-any.whl>
MSYS_NO_PATHCONV=1 docker run --rm -v "C:/chemin/du/depot:/work" smartgrid-b-dev \
  python -m ml.pipeline --source mock --backtest-jours 3
MSYS_NO_PATHCONV=1 docker run --rm -v "C:/chemin/du/depot:/work" smartgrid-b-dev \
  python -m ml.pipeline --source mock --etape scoring --sortie delta --chemin-delta /work/data/delta
```
Avec la vraie Gold, dans la pile de A (profils `base`, `lac`, `ml`) :
```bash
docker compose exec spark python -m ml.pipeline --source gold --chemin-delta s3a://lake/gold --etape tout --backtest-jours 3 --sortie delta
```

## 5. Tests
| Test | Commande | Résultat attendu | Résultat obtenu (date) |
|---|---|---|---|
| Pas de fuite temporelle | `pytest ml/tests/test_features.py` | une perturbation des heures > t − 24 h ne change aucune feature de t | OK (10/12, Windows) |
| Backtest reproductible | `pytest ml/tests` | un scoring passé est identique avec une Gold tronquée à l'instant de scoring | OK (10/12) |
| Modèle meilleur que la référence naïve | `python -m ml.pipeline --source mock` | MAE modèle < MAE naïve | OK : 10,10 kW contre 18,00 (10/12) |
| Scoring | `pytest ml/tests` | 24 lignes par poste et par scoring, colonnes P-02 | OK (10/12) |
| Suite complète | `pytest ml/tests` | 19 tests verts | **19 passed** en 273 s (10/12, Windows) |
| Depuis un clone vierge | `git clone` + venv neuf + `pytest analytics/tests ml/tests` | tous les tests verts | **53 passed** en 10 min 34 s (10/12, Windows) |
| Enregistrement du modèle | conteneur Linux, `python -m ml.pipeline --source mock --backtest-jours 3` | version enregistrée, alias `champion` | OK : version 1 de `prevision_charge_poste` promue `champion`, mêmes métriques que sous Windows (10/12) |
| Chaîne Delta de bout en bout | conteneur Linux : `analytics.build --sortie delta` puis deux fois `ml.pipeline --source gold --etape scoring --sortie delta` | Gold en Delta, modèle chargé depuis le registre, aucun doublon au rejeu | OK : 7 tables Gold, `ml_results` = 576 lignes (4 instants × 144), 0 doublon ; historique Delta : v0 création, v1 `replaceWhere` (10/12) |
| Fuseau dans le conteneur | `from_utc_timestamp` sur Africa/Casablanca | UTC+0 en décembre 2026, UTC+1 en juin 2026 | OK (tzdata 2026f, OpenJDK 17.0.21) (10/12) |
| **Sur la vraie Gold** (Silver de A, 4 semaines, 400 compteurs, 20 postes) | pile de A (`base`, `lac`, `ml`), puis `docker compose exec spark python -m ml.pipeline --source gold --chemin-delta s3a://lake/gold --etape tout --backtest-jours 3 --sortie delta` | modèle meilleur que la référence naïve, version enregistrée | **code 0** ; MAE 1,13 kW contre 11,55 (naïve) ; RMSE 1,54 contre 19,15 ; rappel des surcharges 0,87 contre 0,35, précision 0,80 contre 0,25 (23 surcharges réelles en test) ; seuil retenu 98 % ; version 1 promue `champion` (16/12) |
| Règle de promotion | `pytest ml/tests/test_promotion.py` | refus si la MAE ou le rappel des surcharges est moins bon que la référence naïve | 5 réussis (16/12) |
| Rechargement depuis MLflow | même commande avec `--etape scoring` | modèle `champion` chargé, `ml_results` écrit | code 0, sans erreur (16/12). Pendant l'entraînement, une trace Java apparaît : MLflow essaie d'abord d'écrire le modèle avec Spark directement vers `mlflow-artifacts:/`, puis passe par une copie locale. Sans conséquence, le modèle se recharge |

### Résultats du run de référence (mocks, 26 jours, 6 postes dont 2 sous-dimensionnés)
Découpage : 2 016 lignes d'entraînement, 288 de validation, 432 de test (3 derniers jours).

| Métrique (test) | Modèle GBT | Référence naïve |
|---|---|---|
| MAE (kW) | 10,10 | 18,00 |
| RMSE (kW) | 14,81 | 26,31 |
| Rappel des surcharges | 0,81 | 0,14 |
| Précision des surcharges | 0,53 | 0,15 |

Il y a 21 surcharges réelles dans le jeu de test.

Backtest (scoring à minuit, 6 postes × 24 h = 144 lignes par instant) :

| Instant de scoring | Surcharges prévues | Surcharges réelles | MAE (kW) |
|---|---|---|---|
| 16/12 | 0 | 0 | 4,57 |
| 17/12 | 14 | 18 | 14,55 |
| 18/12 | 18 | 3 | 11,18 |
| 19/12 (futur) | 0 | inconnu | n/a |

Le 18/12 montre le prix du choix « rappel d'abord » : beaucoup de fausses alertes sur une journée plus calme que la semaine précédente, car le modèle s'appuie surtout sur `retard_168h`. Le seuil de décision retenu est de 100 %. Features les plus importantes : `retard_168h` (0,82), puis `meme_heure_moy_7j` (0,11). Le profil hebdomadaire domine, ce qui est attendu avec les mocks.

## 6. Décisions et contrats produits
- **P-02 révisé** (colonnes `seuil_decision_pct` et `taux_charge_reel_pct`, écriture idempotente par `scoring_ts`, backtest) : voir [decisions.md](../decisions.md).
- **Cible** : le taux de charge maximal horaire (%), et non la charge en kW. Il se compare d'un poste à l'autre, quelle que soit la capacité, et la charge en kW s'en déduit.
- **Seuil de décision** : choisi sur la validation (grille de 80 à 100 %) en maximisant F2. Rater une surcharge coûte plus cher qu'une fausse alerte, d'où un poids double sur le rappel.
- **Promotion** : l'alias `champion` n'est posé que si le modèle bat la référence naïve en MAE **et** détecte au moins autant de surcharges qu'elle (rappel), sur le test (PR #22).

## 7. Ce que chacun doit savoir expliquer à l'oral
**Le responsable :**
- Features glissantes et fuite temporelle : toutes les features de t s'arrêtent à t − 24 h, et des fenêtres `RANGE` sur un numéro d'heure résistent aux heures manquantes. Un test le prouve.
- Validation temporelle (pas de découpage aléatoire) : entraînement, puis 2 jours de validation, puis 3 jours de test.
- MAE et RMSE (le RMSE pénalise les grosses erreurs) ; rappel et précision sur les surcharges, une classe rare, d'où le choix du seuil par F2.
- MLflow : expérience, runs, registre, versions, alias `champion`.

**L'autre membre (niveau « comprendre et résumer ») :**
- Le modèle prévoit le taux de charge de chaque poste pour chacune des 24 prochaines heures. On le juge contre la référence « même heure hier ».
- Les prévisions se lisent dans `ml_results` ; la colonne `est_surcharge_prevue` alimente le tableau de bord.

## 8. Définition de « terminé »
- [x] La phase tourne depuis un clone vierge (commandes de la section 4)
- [x] Les tests de la section 5 passent, et leur résultat est consigné
- [x] Le présent document est à jour
- [x] Les contrats sont consignés dans `docs/decisions.md`
- [ ] La PR est relue et approuvée par l'autre membre
- [ ] La phase est validée par le binôme en réunion (date : )

## 9. Journal
| Date | Événement, problème ou décision |
|---|---|
| 2026-12-10 | Phase démarrée en avance, sur mocks, en attendant la réponse de A sur la PR #4 (plan B). |
| 2026-12-10 | Pièges de fuseau PySpark : un datetime naïf est interprété dans le fuseau de la machine. On utilise des datetimes UTC « aware » et on extrait les heures par Spark. |
| 2026-12-10 | NumPy 2 et pandas 3 sont incompatibles avec Spark 3.5 : versions fixées à 1.26.4 et 2.2.3. |
| 2026-12-10 | Premier run sur 21 jours : le test tombait sur un week-end avec une seule surcharge. Passé à 26 jours de mocks et 2 postes sous-dimensionnés (R-04, R-08). |
| 2026-12-10 | Sous Windows, le modèle ne peut pas être enregistré (Spark exige `winutils.exe`). Le run le signale par l'étiquette `modele_enregistre=non`. On ajoute une image Linux temporaire. |
| 2026-12-10 | Build de l'image en échec : délai réseau dépassé sur pyspark (317 Mo). Ajout de tentatives, d'un cache pip et d'un contexte facultatif `--build-context wheels=<dossier>` pour réutiliser une wheel locale. |
| 2026-12-10 | Dans le conteneur : modèle enregistré (version 1, `champion`), chaîne Gold → `ml_results` en Delta validée, rejeu sans doublon. |
| 2026-12-16 | **Règle de promotion durcie** (remarque de A) : le modèle n'est promu que s'il bat la référence naïve sur la MAE **et** s'il ne détecte pas moins de surcharges qu'elle (rappel). Une MAE meilleure seule ne suffisait pas, alors que le sujet est de détecter les surcharges. Le motif est enregistré dans MLflow (étiquette `decision_promotion`). Sur la vraie Gold : version 2 promue (MAE 1,13 contre 11,55 ; rappel 0,87 contre 0,35). 5 tests (`ml/tests/test_promotion.py`). |
| 2026-12-16 | Premier entraînement sur la vraie Gold, construite depuis la Silver de A : le modèle est **10 fois** plus précis que la référence naïve (MAE 1,13 kW contre 11,55). Le décalage d'une semaine (`retard_168h`) porte 90 % de l'importance : les données du générateur sont très régulières d'une semaine à l'autre, à dire à l'oral. |
