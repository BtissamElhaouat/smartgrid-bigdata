# analytics/ : couche Gold et cube Spark SQL

**Propriétaire :** B (Btissam). Phase 5 : voir [docs/phases/phase_05_gold_cube.md](../docs/phases/phase_05_gold_cube.md). Schéma de référence : **P-01** dans [docs/decisions.md](../docs/decisions.md).

## Lancer
Prérequis : Java 17 et Python 3.11.

```bash
uv venv --python 3.11 .venv
uv pip install --python .venv/Scripts/python.exe -r analytics/requirements.txt   # Linux : .venv/bin/python
.venv/Scripts/python.exe -m analytics.build --source mock     # Gold + cube sur mocks, en mémoire
.venv/Scripts/python.exe -m pytest analytics/tests            # tests
```

Sur Fabric ou Linux : `python -m analytics.build --source silver --sortie delta --date-debut ... --date-fin ...`. Dans la pile locale (plan B), la Silver de A est dans `s3a://lake/silver` : ajouter `--chemin-silver s3a://lake/silver --chemin-delta s3a://lake/gold` (ou la variable `SMARTGRID_CHEMIN_SILVER`), depuis le conteneur Spark : `docker compose --profile lac exec spark python -m analytics.build ...`. Les jars Delta de l'image sont utilisés tels quels, sans téléchargement. Sous Windows, Spark ne peut pas écrire de fichiers sans `winutils.exe` ; tout le reste fonctionne en mémoire.

## Contenu
| Chemin | Rôle |
|---|---|
| `build.py` | Point d'entrée : construit, contrôle (code 2 en cas d'échec) puis écrit ou affiche |
| `config.py` | Paramètres : seuils, facteur de puissance, fuseau, tranches horaires |
| `mocks/generer.py` | Vues `silver_*` simulées, conformes aux brouillons C-02, C-03, C-04 (hypothèses H1 à H6) |
| `gold/sql/` | Une requête Spark SQL par table Gold, exécutées dans l'ordre |
| `gold/pipeline.py` | Exécution des SQL (vues temporaires `gold_*`) et du cube |
| `gold/controles.py` | Conservation de l'énergie, capacités, postes référencés, total du cube |
| `cube/gold_cube_charge.sql` | Cube `ROLLUP(secteur, poste_id), CUBE(tranche_horaire, type_client)` par date |
| `cube/requetes_types.sql` | Requêtes types (top 10 en pointe, énergie par secteur × type, surcharges par tranche…) |
| `tests/` | Tests pytest, en mémoire, sur Spark `local[2]` |

## Tables produites
`gold_dim_poste`, `gold_dim_temps`, `gold_fact_conso_horaire`, `gold_fact_charge_poste_horaire`, `gold_fact_surcharge`, `gold_profil_conso_client`, `gold_cube_charge`.
