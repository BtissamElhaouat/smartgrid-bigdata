"""Droit à l'effacement en Bronze : ne pas réécrire un client effacé quand Kafka est relu.

Les topics CDC et `releve` gardent tout (`retention.ms=-1`) : sans filtre, un rejeu avec un nouveau point
de reprise remettrait dans Bronze ce que le script d'effacement de B vient de supprimer. À
l'ingestion, on écarte donc, pour les clients de `silver_effacement_client` :

- les événements CDC `client` et `contrat` (identifiés par le HMAC de leur `client_id`) ;
- les relevés de leurs compteurs (`silver_effacement_compteur`) pendant la période du contrat.

Les messages restent lisibles dans Kafka : c'est la limite de cette solution. Tant que personne n'est
effacé, rien n'est filtré et Bronze reste la copie fidèle de Kafka.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from lakehouse.silver import effacement, referentiel

from . import tables

TABLES_CLIENT = (tables.table_cdc("client"), tables.table_cdc("contrat"))


def filtrer(spark: SparkSession, lignes: DataFrame, table: str) -> DataFrame:
    """Retire d'un lot de lignes Bronze celles des clients effacés."""
    if table != tables.TABLE_RELEVE and table not in TABLES_CLIENT:
        return lignes
    liste = effacement.lire_liste(spark, effacement.chemin(effacement.TABLE_LISTE))
    if not liste.limit(1).count():
        return lignes

    if table == tables.TABLE_RELEVE:
        effaces = effacement.lire_compteurs(spark, liste)
        return (
            lignes
            if effaces is None
            else effacement.ecarter_compteurs(lignes, effaces, "mesure_ts")
        )

    sel = (
        referentiel.sel_pseudonymisation()
    )  # sans sel on s'arrête : ne pas réécrire un effacé
    pseudo = F.udf(
        lambda client_id: referentiel.pseudonyme(sel, client_id), T.StringType()
    )
    client_id = F.coalesce(
        F.get_json_object("apres", "$.client_id"),
        F.get_json_object("avant", "$.client_id"),
    )
    return (
        lignes.withColumn("client_pseudo_id", pseudo(client_id))
        .join(liste, "client_pseudo_id", "left_anti")
        .select(*lignes.columns)
    )
