# Phase 2 : Jeu de données et générateur

> Prérempli à partir de [phase_template.md](../phase_template.md) pendant la phase 0. Le responsable de la phase le complète et le tient à jour.

| Champ | Valeur |
|---|---|
| Responsable | A (Hamza) |
| Appui | B (Btissam) |
| Branche(s) | `feat/a-phase2-generateur` |
| Créneau prévu | S2 (12 déc.) (voir [planning.md](../planning.md)) |
| Statut | En relecture |

## 1. Objectif
Simuler des relevés de compteurs réalistes (courbes journalières et saisonnières, pics, anomalies injectées) et la base Postgres (clients, contrats, compteurs, postes, interventions) avec des données personnelles fictives.

## 2. Entrées et contrats consommés
| Contrat | Statut au démarrage | Remarque (mocks ?) |
|---|---|---|
| C-01 Services Docker | À figer | non consommé pour l'historique ; Kafka et Postgres testés avec des doublures |

## 3. Livrables
- [x] `ingestion/generator/generate_data.py`
- [x] `docs/data_dictionary.md`
- [ ] Profils types résidentiel, commercial et industriel validés avec B
- [x] Quelques postes volontairement proches de leur capacité (surcharges observables)
- [ ] Contrats **C-02** et **C-03** figés

## 4. Comment lancer
Depuis un clone vierge :
```bash
python -m pip install -r ingestion/requirements.txt
python -m ingestion.generator.generate_data historique
python -m ingestion.generator.generate_data direct --slots 4
# détails et options : ingestion/README.md
```

## 5. Tests
| Test | Commande | Résultat attendu | Résultat obtenu (date) |
|---|---|---|---|
| Courbes plausibles | `graphique d'un poste par type` | pics matin et soir (résidentiel), journée (commercial) |  |
| Anomalies présentes | `comptage par type d'anomalie` | taux conformes à C-02 | conformes (test automatique, 11/12) |
| Tests automatiques | `python -m pytest ingestion/tests` | tout réussi | 43 réussis (11/12) |

## 6. Décisions et contrats produits
C-02, C-03. Voir [decisions.md](../decisions.md).

## 7. Ce que chacun doit savoir expliquer à l'oral
**Le responsable :**
- Modèle de génération des courbes et des anomalies
- Données personnelles fictives et schéma Postgres

**L'autre membre (niveau « comprendre et résumer ») :**
- Quelles anomalies on injecte et pourquoi
- Comment un compteur est rattaché à un poste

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
| 2026-12-11 | Générateur écrit et aligné sur les hypothèses H1 à H6 de P-01 ; C-02 et C-03 proposés. Kafka et Postgres réels non testés (attente du Compose). |
| 2026-12-11 | Volume par défaut : 3 postes sur 20 en surcharge réelle (1,45 % des pas). Les anomalies `pic` ajoutent de courtes fausses surcharges sur tous les postes : Silver doit les détecter. |
