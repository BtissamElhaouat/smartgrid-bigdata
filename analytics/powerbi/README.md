# Tableau de bord Power BI (phase 8, B)

Power BI Desktop lit **uniquement** les vues du schéma Postgres `publication`, alimentées par
`python -m analytics.publier`. Il ne voit aucune donnée au niveau client. La consommation par
type de client est masquée quand un segment compte moins de 3 compteurs actifs (seuil k,
voir [governance](../../governance/README.md)).

## 1. Préparer les données

Pile démarrée (`base`, `lac`), Gold et `ml_results` construits (phases 5 et 6), puis :

```bash
docker compose exec spark python -m analytics.publier
```

Code 0 : six tables copiées dans `gold`, six vues créées dans `publication`, et l'énergie
publiée égale à celle de la Gold.

## 2. Se connecter depuis Power BI Desktop

1. **Accueil → Obtenir les données → Base de données PostgreSQL.**
2. Serveur : `localhost` (port 5432, ouvert sur 127.0.0.1 par le Compose). Base : la valeur de
   `POSTGRES_DB` dans `.env`. Mode : **Importer**.
3. Identifiants : **Base de données**, avec l'utilisateur et le mot de passe de `.env`
   (`POSTGRES_USER`, `POSTGRES_PASSWORD`). En production, on utiliserait un compte membre de
   `sg_lecture_publication`, qui ne voit que `publication` (voir `governance/roles`).
4. Cocher les six vues `publication.*` : `dim_poste`, `dim_temps`, `charge_poste_horaire`,
   `surcharge`, `conso_type_client`, `prevision`. **Charger.**

## 3. Modèle (vue Modèle)

Relations, toutes en « un à plusieurs », filtre dans un seul sens :

| De (un) | Vers (plusieurs) |
|---|---|
| `dim_poste[poste_id]` | `charge_poste_horaire[poste_id]`, `surcharge[poste_id]`, `conso_type_client[poste_id]`, `prevision[poste_id]` |
| `dim_temps[heure_ts]` | `charge_poste_horaire[heure_ts]`, `conso_type_client[heure_ts]` |

Les horodatages sont en UTC. Pour l'affichage, utiliser `dim_temps[heure_locale]` (fuseau
Africa/Casablanca, UTC+0 depuis le 20/09/2026).

Dans `dim_poste`, déclarer `latitude` et `longitude` en catégorie **Latitude** et
**Longitude** (onglet Outils de colonne).

## 4. Mesures DAX

Créer une table vide `Mesures` (Accueil → Entrer des données), puis :

```dax
Énergie (MWh) = DIVIDE(SUM(charge_poste_horaire[energie_kwh]), 1000)

Taux de charge max (%) = MAX(charge_poste_horaire[taux_charge_max_pct])

Heures en surcharge = CALCULATE(COUNTROWS(charge_poste_horaire), charge_poste_horaire[est_surcharge] = TRUE())

Épisodes de surcharge = COUNTROWS(surcharge)

Durée moyenne d'un épisode (min) = AVERAGE(surcharge[duree_min])

Postes en surcharge = CALCULATE(DISTINCTCOUNT(surcharge[poste_id]))

Charge prévue (kW) = CALCULATE(AVERAGE(prevision[charge_prevue_kw]), prevision[est_dernier_scoring] = TRUE())

Charge réelle (kW) = AVERAGE(prevision[charge_reelle_kw])

Erreur absolue moyenne (kW) =
AVERAGEX(
    FILTER(prevision, NOT ISBLANK(prevision[charge_reelle_kw])),
    ABS(prevision[charge_prevue_kw] - prevision[charge_reelle_kw])
)

Surcharges prévues (24 h) = CALCULATE(COUNTROWS(prevision), prevision[est_dernier_scoring] = TRUE(), prevision[est_surcharge_prevue] = TRUE())

Segments masqués (k) = CALCULATE(COUNTROWS(conso_type_client), conso_type_client[est_masque] = TRUE())
```

## 5. Pages du rapport

**Page 1, « Vue d'ensemble »**
- Cartes : `Énergie (MWh)`, `Épisodes de surcharge`, `Postes en surcharge`, `Durée moyenne d'un épisode (min)`.
- **Carte** (visuel Carte ou Azure Maps) : latitude et longitude de `dim_poste`, taille = `Heures en surcharge`, info-bulle = `poste_nom`, `capacite_kw`. C'est la « carte des surcharges ».
- Histogramme : `Heures en surcharge` par `dim_temps[tranche_horaire]` (creuse, pleine, pointe).
- Segments : `dim_poste[secteur]`, `dim_temps[date]`.

**Page 2, « Charge par poste »**
- Courbe : `Taux de charge max (%)` par `dim_temps[heure_locale]`, filtrée par un segment `dim_poste[poste_nom]`, avec une ligne constante à 100 % (volet Analyse → Ligne constante).
- Matrice : postes en lignes, `dim_temps[jour_semaine]` en colonnes, `Taux de charge max (%)`, mise en forme conditionnelle en dégradé (vert → rouge).
- Tableau des épisodes : `surcharge[poste_id]`, `debut_ts`, `duree_min`, `taux_charge_pic_pct`, `energie_excedentaire_kwh`, trié par pic décroissant.

**Page 3, « Prévision à 24 h »**
- Courbe : axe `prevision[cible_ts]`, valeurs `charge_prevue_kw` et `charge_reelle_kw`, segment sur `poste_id`. Montre la prévision contre le réel (backtest).
- Cartes : `Erreur absolue moyenne (kW)`, `Surcharges prévues (24 h)`.
- Tableau : postes avec `est_surcharge_prevue` = Vrai sur le dernier scoring.

**Page 4, « Clients par segment »** (illustration du seuil k)
- Histogramme empilé : `conso_type_client[energie_kwh]` par `poste_id` et `type_client`.
- Carte : `Segments masqués (k)`, avec le texte « segments de moins de 3 compteurs masqués (RGPD) ».

## 6. Enregistrer

- Enregistrer sous `analytics/powerbi/smartgrid.pbix`. Ce fichier contient une **copie des données** (fictives) : vérifier qu'aucun mot de passe n'y est enregistré (Fichier → Options → Paramètres de la source de données : effacer les autorisations avant de commiter), ou ne pas le commiter et ne joindre que les captures.
- Captures de chaque page dans `docs/captures/powerbi_*.png` pour le rapport.

## Secours : Superset (D-007)

Si Power BI Desktop n'est pas disponible, les mêmes vues `publication.*` se branchent dans
Superset (URI `postgresql://<user>:<mot de passe>@postgres:5432/<base>`).
