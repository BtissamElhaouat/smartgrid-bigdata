# ml/ : prévision de charge à 24 h et détection de surcharge

**Propriétaire :** B (Btissam). Phase 6 : voir [docs/phases/phase_06_ml.md](../docs/phases/phase_06_ml.md).

Le modèle prévoit, pour chaque poste et chacune des 24 heures à venir, le **taux de charge maximal** (`taux_charge_max_pct`). Il en déduit la charge prévue en kW et signale une **surcharge prévue** quand le taux dépasse un seuil de décision. Les résultats vont dans `ml_results` (contrat **P-02**, voir [docs/decisions.md](../docs/decisions.md)).

## Modules

| Fichier | Rôle |
|---|---|
| `config.py` | `ParametresML` : horizon, seuil métier (100 %), grille de seuils, β, découpage, hyperparamètres GBT, noms MLflow |
| `features.py` | Features en Spark SQL à partir de `gold_fact_charge_poste_horaire`, `gold_fact_conso_horaire` et `gold_dim_poste` |
| `entrainement.py` | Découpage temporel, GBTRegressor, référence naïve, choix du seuil, journalisation MLflow |
| `metriques.py` | MAE, RMSE (kW et %), rappel, précision et F1 sur les surcharges, F-bêta, choix du seuil |
| `suivi.py` | Configuration de MLflow (SQLite local par défaut), enregistrement du modèle, alias `champion` |
| `scoring.py` | Prévision des 24 h qui suivent un instant de scoring, au format `ml_results` |
| `pipeline.py` | Point d'entrée `python -m ml.pipeline` (entraînement et/ou scoring) |
| `docker/Dockerfile` | Environnement Linux **temporaire** de B, en attendant le service Spark de A (C-01) |

## Features (aucune fuite temporelle)

Pour prédire l'heure `t`, on ne lit que des heures `≤ t − 24 h` : le scoring se fait 24 h à l'avance.

- Retards : 24 h, 48 h, 72 h, 168 h (même heure la semaine précédente).
- Fenêtres glissantes terminées à `t − 24 h` : moyenne et maximum sur 24 h et sur 7 jours.
- Moyenne de la même heure sur les 7 derniers jours.
- Calendrier local (Africa/Casablanca) : heure, jour de semaine, week-end, jour férié fixe.
- Poste : capacité (kVA), part résidentielle, commerciale et industrielle de la consommation.

Les fenêtres sont des `RANGE BETWEEN n PRECEDING AND m PRECEDING` sur un numéro d'heure : une heure manquante ne décale donc pas les fenêtres.

## Lancer

```bash
# Windows, venv local : tout en mémoire sur les mocks (le modèle n'est pas enregistré : pas de winutils)
python -m ml.pipeline --source mock --backtest-jours 3

# Linux (conteneur temporaire) : enregistrement du modèle et écriture Delta
docker build -t smartgrid-b-dev -f ml/docker/Dockerfile ml
# connexion lente : ajouter --build-context wheels=<dossier contenant pyspark-3.5.3-py2.py3-none-any.whl>
docker run --rm -v "$PWD:/work" smartgrid-b-dev python -m ml.pipeline --source mock --backtest-jours 3
docker run --rm -v "$PWD:/work" smartgrid-b-dev python -m ml.pipeline --source mock --etape scoring --sortie delta --chemin-delta /work/data/delta

# Tests
pytest ml/tests
```

Avec Git Bash sous Windows, préfixez `docker run` de `MSYS_NO_PATHCONV=1` et utilisez un chemin `C:/...` pour le volume.

Variables d'environnement : `MLFLOW_TRACKING_URI` (sinon SQLite dans `mlruns/mlflow.db`) et `ML_DOSSIER_MLRUNS` (dossier local de MLflow). `mlruns/` et `data/` ne sont pas versionnés.

Codes de retour : `0` succès, `1` erreur technique, `2` historique insuffisant (8 jours nécessaires avant le premier instant prédit).
