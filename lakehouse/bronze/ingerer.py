"""Kafka vers Bronze : relevés et CDC Postgres écrits en tables Delta.

    python -m lakehouse.bronze.ingerer --mode une-fois     # traite ce qui est en attente puis s'arrête
    python -m lakehouse.bronze.ingerer --mode continu      # tourne en continu (micro-lots de 10 s)

À lancer dans le conteneur Spark (profils `base` et `lac`). L'écriture est **idempotente** : une ligne
Bronze est identifiée par (`_kafka_partition`, `_kafka_offset`) et insérée une seule fois. Rejouer
le journal Kafka (nouveau `--checkpoint`) ne crée donc aucun doublon : c'est le rejeu Kappa.

Codes de retour : 0 succès, 1 erreur technique.
"""

from __future__ import annotations

import argparse
import os
import sys
import time
from datetime import UTC, datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse import metriques

from . import effacement, tables
from .transformations import vers_cdc, vers_releve

TRANSFORMATIONS = {tables.TABLE_RELEVE: vers_releve} | {
    tables.table_cdc(e): vers_cdc for e in tables.ENTITES_CDC
}


def _fusionner(spark: SparkSession, lignes: DataFrame, chemin: str) -> int:
    """Insère les lignes absentes de la table Delta ; rend le nombre de lignes du lot."""
    from delta.tables import DeltaTable

    nombre, plus_petit, plus_grand = lignes.agg(
        F.count(F.lit(1)), F.min("_kafka_offset"), F.max("_kafka_offset")
    ).first()
    if not nombre:  # tout le lot concernait des clients effacés
        return 0
    if not DeltaTable.isDeltaTable(spark, chemin):
        lignes.write.format("delta").save(chemin)
        return nombre
    # Les bornes sur l'offset laissent Delta ignorer les fichiers hors du lot.
    (
        DeltaTable.forPath(spark, chemin)
        .alias("t")
        .merge(
            lignes.alias("s"),
            "t._kafka_partition = s._kafka_partition AND t._kafka_offset = s._kafka_offset "
            f"AND t._kafka_offset BETWEEN {plus_petit} AND {plus_grand}",
        )
        .whenNotMatchedInsertAll()
        .execute()
    )
    return nombre


def ecrire_lot(
    spark: SparkSession, messages: DataFrame, base: str | None = None
) -> dict[str, int]:
    """Répartit un lot de messages Kafka bruts dans les tables Bronze. Rend les lignes par table."""
    messages.persist()
    ecrites: dict[str, int] = {}
    try:
        topics = [r[0] for r in messages.select("topic").distinct().collect()]
        for topic in sorted(topics):
            table = tables.table_du_topic(topic)
            if table is None:
                continue
            lignes = TRANSFORMATIONS[table](messages.filter(messages.topic == topic))
            lignes = effacement.filtrer(spark, lignes, table)
            ecrites[table] = _fusionner(spark, lignes, tables.chemin(table, base))
    finally:
        messages.unpersist()
    return ecrites


def demarrer(
    spark: SparkSession,
    bootstrap: str,
    checkpoint: str,
    mode: str,
    base: str | None = None,
    max_offsets: int = 200_000,
):
    lecture = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribePattern", tables.MOTIF_TOPICS)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", max_offsets)
        .load()
    )

    def lot(messages: DataFrame, numero: int) -> None:
        ecrites = ecrire_lot(spark, messages, base)
        detail = ", ".join(f"{t}={n}" for t, n in sorted(ecrites.items())) or "rien"
        heure = datetime.now(UTC).strftime("%H:%M:%S")
        print(f"{heure} lot {numero} : {detail}", flush=True)
        if ecrites:
            metriques.pousser(
                "bronze_ingestion",
                [
                    ("smartgrid_bronze_dernier_lot_timestamp_seconds", time.time(), {}),
                    ("smartgrid_bronze_dernier_lot_lignes", sum(ecrites.values()), {}),
                ],
            )

    ecriture = lecture.writeStream.foreachBatch(lot).option(
        "checkpointLocation", checkpoint
    )
    ecriture = (
        ecriture.trigger(availableNow=True)
        if mode == "une-fois"
        else ecriture.trigger(processingTime="10 seconds")
    )
    return ecriture.start()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--mode", choices=["une-fois", "continu"], default="une-fois")
    parser.add_argument(
        "--checkpoint",
        default=os.environ.get("BRONZE_CHECKPOINT", tables.CHECKPOINT_DEFAUT),
        help="point de reprise du flux ; un nouveau dossier relit Kafka depuis le début (rejeu)",
    )
    # Arguments communs des jobs appelés par Airflow (C-05) : Bronze suit les offsets Kafka, pas des dates.
    parser.add_argument("--date-debut", help="ignoré (argument commun C-05)")
    parser.add_argument("--date-fin", help="ignoré (argument commun C-05)")
    parser.add_argument(
        "--max-offsets",
        type=int,
        default=200_000,
        help="messages au plus par lot (borne la mémoire)",
    )
    args = parser.parse_args(argv)
    try:
        spark = SparkSession.builder.appName("bronze-ingestion").getOrCreate()
        spark.sparkContext.setLogLevel("ERROR")
        requete = demarrer(
            spark,
            os.environ["KAFKA_BOOTSTRAP_SERVERS"],
            args.checkpoint,
            args.mode,
            max_offsets=args.max_offsets,
        )
        requete.awaitTermination()
        spark.stop()
    except Exception as erreur:  # noqa: BLE001 : toute panne technique donne le code 1
        print(f"erreur technique : {erreur}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
