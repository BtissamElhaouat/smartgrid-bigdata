# ml/ : prévision de charge à 24 h et détection de surcharge

**Propriétaire :** B (Btissam). Phase 6 : voir [docs/phases/phase_06_ml.md](../docs/phases/phase_06_ml.md).

Ce dossier calculera des features glissantes à partir de la Gold, entraînera un modèle Spark MLlib qui prévoit la charge horaire de chaque poste à 24 h (en le comparant à une référence naïve), en déduira les surcharges prévues, suivra les runs dans MLflow et écrira le scoring dans `ml_results`.

Organisation prévue :
- `features/` : lags, moyennes mobiles, variables calendaires, mix de types de client (table `ml_features_poste`).
- `train/` : entraînement, validation temporelle, journalisation MLflow, enregistrement du modèle.
- `scoring/` : chargement du modèle enregistré et écriture dans `ml_results` (brouillon **P-02** dans [docs/decisions.md](../docs/decisions.md)).
- `tests/` : absence de fuite temporelle, forme des sorties.

Métriques suivies : MAE, RMSE, rappel et précision sur les heures en surcharge.
