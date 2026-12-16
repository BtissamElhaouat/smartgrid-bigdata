"""Compte les lignes d'un client dans chaque couche du lac (démonstration de l'effacement).

À lancer avant puis après `governance.rgpd.effacement --executer`, dans le conteneur Spark :

    docker compose exec spark python -m governance.rgpd.etat_client --client-id CLI-000001

Codes de retour : 0 comptage affiché, 1 erreur technique.
"""

from __future__ import annotations

import argparse
import logging
import os
import sys

from governance.rgpd.effacement import pseudonymiser

LOG = logging.getLogger("governance.etat_client")


def compter(spark, racine: str, client_id: str, pseudo: str) -> dict[str, int]:
    """Lignes du client par table ; les relevés sont cherchés par ses compteurs connus."""
    from pyspark.sql import functions as F

    def lire(couche: str, table: str):
        from delta.tables import DeltaTable

        chemin = f"{racine.rstrip('/')}/{couche}/{table}"
        if not DeltaTable.isDeltaTable(spark, chemin):
            return None
        return spark.read.format("delta").load(chemin)

    def du_client(df):
        return (
            0 if df is None else df.where(F.col("client_pseudo_id") == pseudo).count()
        )

    compteurs: set[str] = set()
    for table in ("silver_compteur", "silver_effacement_compteur"):
        df = lire("silver", table)
        if df is not None:
            compteurs |= {
                r[0]
                for r in df.where(F.col("client_pseudo_id") == pseudo)
                .select("compteur_id")
                .collect()
            }
    LOG.info("compteurs connus du client : %s", sorted(compteurs) or "aucun")

    def releves(couche: str, table: str) -> int:
        df = lire(couche, table)
        if df is None or not compteurs:
            return 0
        return df.where(F.col("compteur_id").isin(sorted(compteurs))).count()

    def cdc(table: str) -> int:
        df = lire("bronze", table)
        if df is None:
            return 0
        cle = F.coalesce(
            F.get_json_object("apres", "$.client_id"),
            F.get_json_object("avant", "$.client_id"),
        )
        return df.where(cle == client_id).count()

    return {
        "bronze_cdc_client": cdc("bronze_cdc_client"),
        "bronze_cdc_contrat": cdc("bronze_cdc_contrat"),
        "bronze_kafka_releve": releves("bronze", "bronze_kafka_releve"),
        "silver_client": du_client(lire("silver", "silver_client")),
        "silver_compteur": du_client(lire("silver", "silver_compteur")),
        "silver_releve": releves("silver", "silver_releve"),
        "silver_quarantaine_releve": releves("silver", "silver_quarantaine_releve"),
        "gold_profil_conso_client": du_client(lire("gold", "gold_profil_conso_client")),
        "silver_effacement_client (liste)": du_client(
            lire("silver", "silver_effacement_client")
        ),
        "silver_effacement_compteur (liste)": du_client(
            lire("silver", "silver_effacement_compteur")
        ),
    }


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO, format="%(levelname)s %(name)s : %(message)s"
    )
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--client-id", required=True)
    p.add_argument(
        "--racine", default=os.environ.get("SMARTGRID_RACINE_LAC", "s3a://lake")
    )
    args = p.parse_args(argv)
    try:
        from pyspark.sql import SparkSession

        pseudo = pseudonymiser(args.client_id, os.environ.get("PSEUDONYME_SEL", ""))
        spark = SparkSession.builder.appName("etat_client").getOrCreate()
        spark.sparkContext.setLogLevel("ERROR")
        print(f"client {args.client_id} (pseudonyme {pseudo[:12]}…)")
        for table, n in compter(spark, args.racine, args.client_id, pseudo).items():
            print(f"  {table:<40} {n:>8}")
        return 0
    except Exception:  # tout échec technique donne le code 1
        LOG.exception("comptage impossible")
        return 1


if __name__ == "__main__":
    sys.exit(main())
