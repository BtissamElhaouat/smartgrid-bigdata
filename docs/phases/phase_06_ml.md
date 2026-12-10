# Phase 6 : Machine Learning : prévision de charge et surcharge

> Prérempli à partir de [phase_template.md](../phase_template.md) pendant la phase 0. Le responsable de la phase le complète et le tient à jour.

| Champ | Valeur |
|---|---|
| Responsable | B (Btissam) |
| Appui | A (Hamza) |
| Branche(s) | `feat/b-phase6-ml` |
| Créneau prévu | S4 (14–15 déc.) (voir [planning.md](../planning.md)) |
| Statut | À faire |

## 1. Objectif
Prévoir la charge horaire à 24 h de chaque poste (Spark MLlib), en déduire les surcharges prévues, suivre les runs dans MLflow, enregistrer le modèle et écrire le scoring dans `ml_results`.

## 2. Entrées et contrats consommés
| Contrat | Statut au démarrage | Remarque (mocks ?) |
|---|---|---|
| P-01 Gold | à vérifier au démarrage |  |
| P-02 ml_results | à vérifier au démarrage |  |

## 3. Livrables
- [ ] `ml/features/` : lags (1 h, 24 h, 168 h), moyennes mobiles, heure, jour, saison, est_weekend, mix de types de client
- [ ] `ml/train/` : référence naïve et modèle MLlib (GBTRegressor) ; validation temporelle
- [ ] Runs MLflow (paramètres, MAE, RMSE, rappel et précision sur les surcharges) et modèle enregistré
- [ ] `ml/scoring/` : écriture dans `ml_results`
- [ ] `ml/tests/`

## 4. Comment lancer
Depuis un clone vierge :
```bash
# à préciser en phase 6
python -m ml.train --date-fin ...
python -m ml.scoring --modele <nom>@<alias>
```

## 5. Tests
| Test | Commande | Résultat attendu | Résultat obtenu (date) |
|---|---|---|---|
| Pas de fuite temporelle | `pytest ml/tests` | aucune feature ne lit après l'heure prédite moins 24 h |  |
| Modèle meilleur que la référence naïve | `run MLflow` | MAE modèle < MAE référence naïve |  |
| Scoring | `pytest` | 24 lignes par poste et par scoring |  |

## 6. Décisions et contrats produits
P-02 ; seuil de décision de la surcharge. Voir [decisions.md](../decisions.md).

## 7. Ce que chacun doit savoir expliquer à l'oral
**Le responsable :**
- Features glissantes et fuite temporelle
- Validation temporelle (pas de split aléatoire)
- MAE, RMSE, rappel sur les surcharges et déséquilibre des classes
- MLflow : runs, registre, versions

**L'autre membre (niveau « comprendre et résumer ») :**
- Ce que prédit le modèle et comment on le juge
- Où lire les prévisions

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
