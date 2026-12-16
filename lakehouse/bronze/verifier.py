"""Contrôle de fidélité de Bronze : chaque message Kafka est présent une fois, et une seule.

    python -m lakehouse.bronze.verifier

Pour chaque table : lignes de Bronze, messages du topic, doublons sur (partition, offset).
Codes de retour : 0 Bronze est fidèle, 1 erreur technique, 2 écart constaté.
"""

from __future__ import annotations

import argparse
import os
import sys
import time

from pyspark.sql import SparkSession

from lakehouse import metriques

from . import effacement, tables
from .ingerer import TRANSFORMATIONS


def comparer(
    spark: SparkSession, bootstrap: str, base: str | None = None
) -> list[dict]:
    resultats = []
    for table in tables.toutes_les_tables():
        topic = tables.topic_de_la_table(table)
        messages = (
            spark.read.format("kafka")
            .option("kafka.bootstrap.servers", bootstrap)
            .option("subscribe", topic)
            .option("startingOffsets", "earliest")
            .option("endingOffsets", "latest")
            .load()
        )
        # Les messages des clients effacés ne doivent pas être en Bronze : on ne les attend pas.
        messages = effacement.filtrer(
            spark, TRANSFORMATIONS[table](messages), table
        ).count()
        chemin = tables.chemin(table, base)
        try:
            bronze = spark.read.format("delta").load(chemin)
            lignes = bronze.count()
            distinctes = (
                bronze.select("_kafka_partition", "_kafka_offset").distinct().count()
            )
        except Exception:  # noqa: BLE001 : table absente = rien d'ingéré
            lignes = distinctes = 0
        resultats.append(
            {
                "table": table,
                "messages": messages,
                "lignes": lignes,
                "doublons": lignes - distinctes,
            }
        )
    return resultats


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    # Arguments communs des jobs appelés par Airflow (C-05) : le contrôle porte sur tout Bronze.
    parser.add_argument("--date-debut", help="ignoré (argument commun C-05)")
    parser.add_argument("--date-fin", help="ignoré (argument commun C-05)")
    parser.parse_args(argv)
    try:
        spark = SparkSession.builder.appName("bronze-verifier").getOrCreate()
        spark.sparkContext.setLogLevel("ERROR")
        resultats = comparer(spark, os.environ["KAFKA_BOOTSTRAP_SERVERS"])
        spark.stop()
    except Exception as erreur:  # noqa: BLE001
        print(f"erreur technique : {erreur}", file=sys.stderr)
        return 1
    maintenant = time.time()
    mesures = [("smartgrid_bronze_verification_timestamp_seconds", maintenant, {})]
    for r in resultats:
        etiquette = {"table": r["table"]}
        mesures += [
            ("smartgrid_bronze_lignes", r["lignes"], etiquette),
            ("smartgrid_bronze_messages_kafka", r["messages"], etiquette),
            (
                "smartgrid_bronze_ecart",
                abs(r["messages"] - r["lignes"]) + r["doublons"],
                etiquette,
            ),
        ]
    metriques.pousser("bronze_verification", mesures)
    ok = True
    for r in resultats:
        bon = r["messages"] == r["lignes"] and r["doublons"] == 0
        ok &= bon
        print(
            f"[{'OK' if bon else 'ECART'}] {r['table']} : {r['lignes']} lignes, "
            f"{r['messages']} messages Kafka, {r['doublons']} doublons"
        )
    return 0 if ok else 2


if __name__ == "__main__":
    sys.exit(main())
