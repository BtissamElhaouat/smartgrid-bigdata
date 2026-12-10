# Phase 8 : Restitution : dashboard métier et monitoring

> Prérempli à partir de [phase_template.md](../phase_template.md) pendant la phase 0. Le responsable de la phase le complète et le tient à jour.

| Champ | Valeur |
|---|---|
| Responsable | A (Hamza) pour Grafana, B (Btissam) pour le dashboard |
| Appui | Relecture croisée |
| Branche(s) | `feat/b-phase8-dashboard, feat/a-phase8-grafana` |
| Créneau prévu | S5 (16 déc.) (voir [planning.md](../planning.md)) |
| Statut | À faire |

## 1. Objectif
Dashboard métier Power BI (charge par poste, carte des surcharges, prévision et réel) et dashboards Grafana de supervision.

## 2. Entrées et contrats consommés
| Contrat | Statut au démarrage | Remarque (mocks ?) |
|---|---|---|
| P-01 Gold | à vérifier au démarrage |  |
| P-02 ml_results | à vérifier au démarrage |  |
| C-06 Métriques | à vérifier au démarrage |  |

## 3. Livrables
- [ ] Rapport Power BI (`.pbix` ou rapport Fabric) et captures dans `docs/`
- [ ] Dashboards Grafana (A)

## 4. Comment lancer
Depuis un clone vierge :
```bash
# Power BI : ouvrir le rapport dans le workspace Fabric (Direct Lake sur gold_* et ml_results)
```

## 5. Tests
| Test | Commande | Résultat attendu | Résultat obtenu (date) |
|---|---|---|---|
| Cohérence des chiffres | `comparaison avec une requête du cube` | mêmes totaux |  |

## 6. Décisions et contrats produits
n/a Voir [decisions.md](../decisions.md).

## 7. Ce que chacun doit savoir expliquer à l'oral
**Le responsable :**
- B : choix des visuels et des mesures DAX ; lecture de la carte des surcharges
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
