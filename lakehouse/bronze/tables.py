"""Correspondance entre les topics Kafka et les tables Bronze."""

from __future__ import annotations

import os

RACINE_DEFAUT = "s3a://lake/bronze"
CHECKPOINT_DEFAUT = "s3a://lake/_checkpoints/bronze"

TOPIC_RELEVE = "releve"
TOPIC_CDC_PREFIXE = "smartgrid.public."
ENTITES_CDC = ("poste", "client", "contrat", "compteur", "intervention")

# Abonnement par motif : un topic qui n'existe pas encore ne bloque pas le démarrage.
MOTIF_TOPICS = r"releve|smartgrid\.public\..*"

TABLE_RELEVE = "bronze_kafka_releve"


def table_cdc(entite: str) -> str:
    return f"bronze_cdc_{entite}"


def table_du_topic(topic: str) -> str | None:
    """Nom de la table Bronze d'un topic, ou None si le topic n'est pas pris en charge."""
    if topic == TOPIC_RELEVE:
        return TABLE_RELEVE
    if topic.startswith(TOPIC_CDC_PREFIXE):
        entite = topic.removeprefix(TOPIC_CDC_PREFIXE)
        return table_cdc(entite) if entite in ENTITES_CDC else None
    return None


def toutes_les_tables() -> list[str]:
    return [TABLE_RELEVE, *(table_cdc(e) for e in ENTITES_CDC)]


def topic_de_la_table(table: str) -> str:
    if table == TABLE_RELEVE:
        return TOPIC_RELEVE
    return TOPIC_CDC_PREFIXE + table.removeprefix("bronze_cdc_")


def racine() -> str:
    return os.environ.get("BRONZE_ROOT", RACINE_DEFAUT).rstrip("/")


def chemin(table: str, base: str | None = None) -> str:
    return f"{base or racine()}/{table}"
