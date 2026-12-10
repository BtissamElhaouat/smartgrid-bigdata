"""Exécution des requêtes types du cube (analytics/cube/requetes_types.sql)."""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from analytics.sql_utils import requetes_nommees

FICHIER_REQUETES = Path(__file__).parent / "requetes_types.sql"


def charger_requetes_types() -> dict[str, str]:
    return requetes_nommees(FICHIER_REQUETES.read_text(encoding="utf-8"))


def executer_requetes_types(spark: SparkSession) -> dict[str, DataFrame]:
    """Renvoie un DataFrame par requête type (évaluation paresseuse)."""
    return {nom: spark.sql(sql) for nom, sql in charger_requetes_types().items()}
