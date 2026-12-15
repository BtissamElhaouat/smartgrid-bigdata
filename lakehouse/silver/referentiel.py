"""Référentiel Silver : état courant des tables Postgres, lu dans le CDC de Bronze.

Pour chaque ligne source, on garde le dernier événement (`lsn` le plus grand) et on écarte les
lignes supprimées (`d`). Les dates arrivent de Debezium en jours depuis 1970.

`client_id` n'entre jamais en Silver : `client_pseudo_id = HMAC-SHA256(sel, client_id)`, avec le sel
de `PSEUDONYME_SEL` (.env). C'est de la **pseudonymisation** : qui détient le sel peut recalculer le
pseudonyme d'un client connu, ce qui permet l'effacement RGPD (phase 9) ; ce n'est pas de
l'anonymisation. Les données personnelles (nom, CIN, adresse, téléphone, e-mail) restent seulement
dans Bronze, que l'effacement devra donc aussi traiter.
"""

from __future__ import annotations

import hashlib
import hmac
import os

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

CLES = {
    "poste": "poste_id",
    "client": "client_id",
    "contrat": "contrat_id",
    "compteur": "compteur_id",
    "intervention": "intervention_id",
}

COLONNES = {
    "poste": {
        "poste_id": "string",
        "poste_nom": "string",
        "secteur": "string",
        "capacite_kva": "double",
        "latitude": "double",
        "longitude": "double",
        "date_mise_service": "date",
    },
    "client": {"client_id": "string", "type_client": "string"},
    "contrat": {"contrat_id": "string", "client_id": "string"},
    "compteur": {
        "compteur_id": "string",
        "contrat_id": "string",
        "poste_id": "string",
        "date_mise_service": "date",
        "date_resiliation": "date",
    },
    "intervention": {
        "intervention_id": "string",
        "compteur_id": "string",
        "type_intervention": "string",
        "date_ouverture": "date",
        "date_cloture": "date",
        "statut": "string",
    },
}
# Colonnes de client volontairement non lues : prenom, nom, cin, adresse, telephone, email.


def pseudonyme(sel: str, client_id: str | None) -> str | None:
    if client_id is None:
        return None
    return hmac.new(sel.encode(), client_id.encode(), hashlib.sha256).hexdigest()


def _colonne_pseudo(sel: str):
    udf = F.udf(lambda valeur: pseudonyme(sel, valeur), T.StringType())
    return udf


def etat_courant(cdc: DataFrame, entite: str) -> DataFrame:
    """Dernière version de chaque ligne de l'entité, colonnes de `COLONNES[entite]`."""
    cle = CLES[entite]
    cle_ligne = F.coalesce(
        F.get_json_object("apres", f"$.{cle}"), F.get_json_object("avant", f"$.{cle}")
    )
    recent = Window.partitionBy("_cle_ligne").orderBy(
        F.col("lsn").desc(), F.col("_kafka_offset").desc()
    )
    derniers = (
        cdc.withColumn("_cle_ligne", cle_ligne)
        .filter(F.col("_cle_ligne").isNotNull())
        .withColumn("_rang", F.row_number().over(recent))
        .filter((F.col("_rang") == 1) & (F.col("operation") != "d"))
    )
    colonnes = []
    for nom, type_ in COLONNES[entite].items():
        brut = F.get_json_object("apres", f"$.{nom}")
        if type_ == "date":
            valeur = F.date_add(F.lit("1970-01-01").cast("date"), brut.cast("int"))
        else:
            valeur = brut.cast(type_)
        colonnes.append(valeur.alias(nom))
    return derniers.select(*colonnes)


def silver_poste(poste: DataFrame) -> DataFrame:
    return poste


def silver_client(client: DataFrame, sel: str) -> DataFrame:
    pseudo = _colonne_pseudo(sel)
    return client.select(pseudo("client_id").alias("client_pseudo_id"), "type_client")


def silver_compteur(compteur: DataFrame, contrat: DataFrame, sel: str) -> DataFrame:
    """Compteur et contrat dénormalisés (un contrat par compteur), titulaire pseudonymisé."""
    pseudo = _colonne_pseudo(sel)
    titulaire = contrat.select(
        "contrat_id", pseudo("client_id").alias("client_pseudo_id")
    )
    return compteur.join(titulaire, "contrat_id", "left").select(
        "compteur_id",
        "poste_id",
        "client_pseudo_id",
        "date_mise_service",
        "date_resiliation",
    )


def silver_intervention(intervention: DataFrame) -> DataFrame:
    return intervention


def sel_pseudonymisation() -> str:
    sel = os.environ.get("PSEUDONYME_SEL", "")
    if len(sel) < 16 or sel == "changer_moi":
        raise RuntimeError(
            "PSEUDONYME_SEL absent ou trop court : lancer python infra/preparer_env.py"
        )
    return sel
