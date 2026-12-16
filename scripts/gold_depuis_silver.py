"""Gold sur les vraies tables Silver : relie `lakehouse/silver` à `analytics/` (code de B).

    python -m scripts.gold_depuis_silver --date-debut "2026-11-30 00:00:00" --date-fin "2026-12-01 00:00:00"

`analytics.build --source silver` lit des tables `silver_*` du catalogue Spark, alors que Silver est
écrite en Delta sur MinIO sans catalogue. Ce script enregistre les tables Silver comme vues dans la
session Spark, puis appelle `analytics.build` dans le même processus (il réutilise la session active) et
écrit la Gold en Delta dans `GOLD_ROOT` (défaut `s3a://lake/gold`). Les arguments qui suivent sont ceux
de `analytics.build` (`--date-debut`, `--date-fin` alignés sur l'heure, seuils...) ; les codes de
retour sont les siens : 0 succès, 1 erreur technique, 2 contrôle Gold en échec.
"""

from __future__ import annotations

import os
import sys

from pyspark.sql import SparkSession

from lakehouse.silver import construire

TABLES_SILVER = ("silver_releve", "silver_compteur", "silver_client", "silver_poste")
GOLD_DEFAUT = "s3a://lake/gold"


def racine_gold() -> str:
    return os.environ.get("GOLD_ROOT", GOLD_DEFAUT).rstrip("/")


def enregistrer_vues(spark: SparkSession) -> None:
    for nom in TABLES_SILVER:
        spark.read.format("delta").load(construire.chemin(nom)).createOrReplaceTempView(
            nom
        )


def main(argv: list[str] | None = None) -> int:
    from analytics import build  # code de B : importé ici pour garder ce module léger

    spark = SparkSession.builder.appName("gold").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    enregistrer_vues(spark)
    return build.main(
        [
            "--source",
            "silver",
            "--sortie",
            "delta",
            "--chemin-delta",
            racine_gold(),
            *(argv or sys.argv[1:]),
        ]
    )


if __name__ == "__main__":
    sys.exit(main())
