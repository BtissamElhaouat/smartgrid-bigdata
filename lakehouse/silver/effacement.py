"""Droit à l'effacement : Silver n'écrit jamais un client inscrit dans `silver_effacement_client`.

B (governance/rgpd) inscrit le `client_pseudo_id` d'un client effacé dans `silver_effacement_client`
(colonnes `client_pseudo_id`, `demande_ts`). Sans filtre, le CDC ou un rejeu du topic `releve`
(rétention illimitée) ferait réapparaître le client : Silver l'écarte donc **à chaque calcul**, en
temps normal comme en rejeu.

Pour un client inscrit :
- il disparaît de `silver_client`, et ses compteurs de `silver_compteur` et `silver_intervention` ;
- ses relevés (`silver_releve`) et leur quarantaine ne sont pas écrits pour la période de son contrat
  (de `date_mise_service` à `date_resiliation` incluse, ouverte si le compteur est en service) ;
  un relevé illisible dont on ignore l'horodatage est écarté dès que son `compteur_id` est reconnu.

Le lien compteur → client est conservé dans `silver_effacement_compteur`, car l'effacement peut
aussi retirer les lignes de Bronze qui permettaient de le recalculer.
"""

from __future__ import annotations

import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

TABLE_LISTE = "silver_effacement_client"
TABLE_COMPTEURS = "silver_effacement_compteur"
COLONNES_COMPTEURS = [
    "compteur_id",
    "client_pseudo_id",
    "date_mise_service",
    "date_resiliation",
]


def chemin(table: str) -> str:
    """Emplacement d'une table Silver (même racine que `construire.racine()`)."""
    return f"{os.environ.get('SILVER_ROOT', 's3a://lake/silver').rstrip('/')}/{table}"


def lire_compteurs(spark: SparkSession, liste: DataFrame) -> DataFrame | None:
    """Compteurs mémorisés des clients de la liste ; None tant que rien n'est mémorisé."""
    from delta.tables import DeltaTable

    memoire = chemin(TABLE_COMPTEURS)
    if not DeltaTable.isDeltaTable(spark, memoire):
        return None
    lus = spark.read.format("delta").load(memoire).select(*COLONNES_COMPTEURS)
    return lus.join(liste, "client_pseudo_id", "left_semi")


def ecarter_du_referentiel(
    compteurs: DataFrame, liste: DataFrame, effaces: DataFrame
) -> DataFrame:
    """`silver_compteur` sans les clients effacés.

    Bronze ne garde plus leurs contrats : un compteur effacé peut arriver sans titulaire
    (`client_pseudo_id` nul). Il est alors reconnu par son `compteur_id`.
    """
    reste = ecarter_clients(compteurs, liste)
    ids = effaces.select("compteur_id").distinct().withColumn("_efface", F.lit(True))
    return (
        reste.join(ids, "compteur_id", "left")
        .filter(F.col("client_pseudo_id").isNotNull() | F.col("_efface").isNull())
        .select(*compteurs.columns)
    )


def lire_liste(spark: SparkSession, chemin: str) -> DataFrame:
    """Pseudonymes à écarter ; vide tant que B n'a effacé personne."""
    from delta.tables import DeltaTable

    if not DeltaTable.isDeltaTable(spark, chemin):
        return spark.createDataFrame([], "client_pseudo_id string")
    return (
        spark.read.format("delta")
        .load(chemin)
        .select("client_pseudo_id")
        .where(F.col("client_pseudo_id").isNotNull())
        .distinct()
    )


def ecarter_clients(df: DataFrame, liste: DataFrame) -> DataFrame:
    """Retire les lignes dont `client_pseudo_id` est dans la liste."""
    return df.join(liste, "client_pseudo_id", "left_anti")


def compteurs_a_ecarter(
    spark: SparkSession,
    compteurs_complets: DataFrame,
    liste: DataFrame,
    chemin_memoire: str,
) -> DataFrame:
    """Compteurs des clients effacés : ceux de ce calcul, plus ceux déjà mémorisés.

    `compteurs_complets` porte `client_pseudo_id` (avant tout filtre). Le résultat est mémorisé
    dans `silver_effacement_compteur`.
    """
    from delta.tables import DeltaTable

    nouveaux = compteurs_complets.join(liste, "client_pseudo_id", "left_semi").select(
        *COLONNES_COMPTEURS
    )
    if DeltaTable.isDeltaTable(spark, chemin_memoire):
        anciens = (
            spark.read.format("delta").load(chemin_memoire).select(*COLONNES_COMPTEURS)
        )
        # Un client retiré de la liste n'est plus à écarter.
        anciens = anciens.join(liste, "client_pseudo_id", "left_semi")
        nouveaux = nouveaux.unionByName(anciens)
    resultat = nouveaux.dropDuplicates(["compteur_id", "client_pseudo_id"]).cache()
    resultat.count()  # fige le résultat avant de réécrire la table lue plus haut
    resultat.write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).save(chemin_memoire)
    return resultat


def ecarter_compteurs(df: DataFrame, effaces: DataFrame, colonne_ts: str) -> DataFrame:
    """Retire les lignes d'un compteur effacé pendant la période de son contrat.

    Une ligne sans horodatage (relevé illisible) est retirée dès que son compteur est reconnu.
    """
    e = effaces.alias("e")
    dans_la_periode = F.col(colonne_ts).isNull() | (
        (F.col(colonne_ts) >= F.col("e.date_mise_service"))
        & (
            F.col("e.date_resiliation").isNull()
            | (F.col(colonne_ts) < F.date_add(F.col("e.date_resiliation"), 1))
        )
    )
    condition = (df["compteur_id"] == F.col("e.compteur_id")) & dans_la_periode
    return df.join(e, condition, "left_anti")


def ecarter_compteurs_sans_periode(df: DataFrame, effaces: DataFrame) -> DataFrame:
    """Retire les lignes d'un compteur effacé quelle que soit la date (interventions)."""
    return df.join(effaces.select("compteur_id").distinct(), "compteur_id", "left_anti")
