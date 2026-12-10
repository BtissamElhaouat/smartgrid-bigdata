"""Construction des tables Gold et du cube à partir des vues ou tables `silver_*`."""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from analytics.config import ParametresGold
from analytics.sql_utils import rendre

DOSSIER_SQL = Path(__file__).parent / "sql"
FICHIER_CUBE = Path(__file__).parent.parent / "cube" / "gold_cube_charge.sql"

# Ordre d'exécution : chaque fichier crée une vue temporaire du même nom.
ETAPES_GOLD = (
    ("gold_tmp_releve_enrichi", "00_releve_enrichi.sql"),
    ("gold_dim_poste", "01_gold_dim_poste.sql"),
    ("gold_dim_temps", "02_gold_dim_temps.sql"),
    ("gold_fact_conso_horaire", "03_gold_fact_conso_horaire.sql"),
    ("gold_fact_charge_poste_horaire", "04_gold_fact_charge_poste_horaire.sql"),
    ("gold_fact_surcharge", "05_gold_fact_surcharge.sql"),
    ("gold_profil_conso_client", "06_gold_profil_conso_client.sql"),
)

DATE_MIN = "1970-01-01 00:00:00"
DATE_MAX = "9999-12-31 00:00:00"


def _variables(
    params: ParametresGold, date_debut: str | None, date_fin: str | None
) -> dict[str, str]:
    variables = params.variables_sql()
    variables["date_debut"] = date_debut or DATE_MIN
    variables["date_fin"] = date_fin or DATE_MAX
    return variables


def construire_gold(
    spark: SparkSession,
    params: ParametresGold | None = None,
    date_debut: str | None = None,
    date_fin: str | None = None,
) -> dict[str, DataFrame]:
    """Exécute les SQL Gold dans l'ordre et renvoie les DataFrames (vues temporaires).

    Args:
        date_debut, date_fin: fenêtre [début, fin[ sur mesure_ts (UTC, « AAAA-MM-JJ[ hh:mm:ss] »).
    """
    variables = _variables(params or ParametresGold(), date_debut, date_fin)
    resultats: dict[str, DataFrame] = {}
    for nom, fichier in ETAPES_GOLD:
        df = spark.sql(rendre(DOSSIER_SQL / fichier, variables))
        # Les petites tables intermédiaires sont relues par plusieurs étapes : on les met en cache.
        if nom in ("gold_tmp_releve_enrichi", "gold_dim_poste", "gold_dim_temps"):
            df = df.cache()
        df.createOrReplaceTempView(nom)
        resultats[nom] = df
    return resultats


def construire_cube(
    spark: SparkSession, params: ParametresGold | None = None
) -> DataFrame:
    """Construit gold_cube_charge à partir des vues ou tables gold_* disponibles."""
    df = spark.sql(rendre(FICHIER_CUBE, (params or ParametresGold()).variables_sql()))
    df.createOrReplaceTempView("gold_cube_charge")
    return df
