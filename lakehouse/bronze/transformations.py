"""Du message Kafka à la ligne Bronze.

Bronze est une copie fidèle : le message d'origine est conservé tel quel dans `valeur_brute`, et
les colonnes typées ne sont qu'une lecture de confort. Un message illisible n'est jamais écarté ici :
ses colonnes typées restent nulles et Silver le mettra en quarantaine.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

# Colonnes de métadonnées d'ingestion (CLAUDE.md § 4.1).
METADONNEES = [
    "_ingest_ts",
    "_source",
    "_kafka_partition",
    "_kafka_offset",
    "_kafka_ts",
]


def _socle(messages: DataFrame) -> DataFrame:
    """Colonnes communes à partir de la lecture brute du connecteur Kafka de Spark."""
    return messages.select(
        F.col("key").cast("string").alias("cle"),
        F.col("value").cast("string").alias("valeur_brute"),
        F.current_timestamp().alias("_ingest_ts"),
        F.col("topic").alias("_source"),
        F.col("partition").alias("_kafka_partition"),
        F.col("offset").alias("_kafka_offset"),
        F.col("timestamp").alias("_kafka_ts"),
    )


def vers_releve(messages: DataFrame) -> DataFrame:
    """Relevés (C-02) : champs lus dans le JSON, sans aucune correction."""
    socle = _socle(messages)
    json_ = F.col("valeur_brute")
    return socle.select(
        "cle",
        "valeur_brute",
        F.get_json_object(json_, "$.compteur_id").alias("compteur_id"),
        F.get_json_object(json_, "$.mesure_ts").cast("timestamp").alias("mesure_ts"),
        F.get_json_object(json_, "$.emission_ts")
        .cast("timestamp")
        .alias("emission_ts"),
        F.get_json_object(json_, "$.index_kwh").cast("double").alias("index_kwh"),
        F.get_json_object(json_, "$.puissance_kw").cast("double").alias("puissance_kw"),
        F.get_json_object(json_, "$.tension_v").cast("double").alias("tension_v"),
        *METADONNEES,
    )


def vers_cdc(messages: DataFrame) -> DataFrame:
    """Changements Postgres (C-03) : enveloppe Debezium, lignes avant et après en JSON.

    `operation` : `r` instantané initial, `c` création, `u` modification, `d` suppression.
    Les colonnes de la table source restent dans `avant` et `apres` : Silver les déplie.
    """
    socle = _socle(messages)
    json_ = F.col("valeur_brute")
    return socle.select(
        "cle",
        "valeur_brute",
        F.get_json_object(json_, "$.op").alias("operation"),
        (F.get_json_object(json_, "$.source.ts_ms").cast("double") / 1000)
        .cast("timestamp")
        .alias("evenement_ts"),
        F.get_json_object(json_, "$.source.lsn").cast("long").alias("lsn"),
        F.get_json_object(json_, "$.before").alias("avant"),
        F.get_json_object(json_, "$.after").alias("apres"),
        *METADONNEES,
    )
