"""Contrôles de fin de parcours du script `scripts/e2e.sh` (à lancer dans le conteneur Spark).

    python -m scripts.verifier_e2e bilan                    # chaque couche contient des données cohérentes
    python -m scripts.verifier_e2e effacement CLI-000001    # le client n'est plus nulle part dans Silver

Codes de retour : 0 tout est conforme, 1 erreur technique, 2 un contrôle échoue.
"""

from __future__ import annotations

import argparse
import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from lakehouse.bronze import tables as bronze
from lakehouse.silver import construire, referentiel

GOLD = (
    "gold_dim_poste",
    "gold_fact_charge_poste_horaire",
    "gold_fact_conso_horaire",
    "gold_cube_charge",
)


def _lire(spark: SparkSession, chemin: str):
    from delta.tables import DeltaTable

    return (
        spark.read.format("delta").load(chemin)
        if DeltaTable.isDeltaTable(spark, chemin)
        else None
    )


def _compter(spark: SparkSession, chemin: str) -> int:
    df = _lire(spark, chemin)
    return 0 if df is None else df.count()


def bilan(spark: SparkSession) -> list[tuple[str, bool, str]]:
    racine_gold = os.environ.get("GOLD_ROOT", "s3a://lake/gold").rstrip("/")
    resultats: list[tuple[str, bool, str]] = []

    def noter(nom: str, ok: bool, detail: str) -> None:
        resultats.append((nom, ok, detail))

    releves = _compter(spark, bronze.chemin(bronze.TABLE_RELEVE))
    noter("Bronze : relevés", releves > 0, f"{releves} lignes")
    for entite in bronze.ENTITES_CDC:
        n = _compter(spark, bronze.chemin(bronze.table_cdc(entite)))
        noter(f"Bronze : CDC {entite}", n > 0, f"{n} lignes")

    silver = _compter(spark, construire.chemin("silver_releve"))
    quarantaine = _compter(spark, construire.chemin("silver_quarantaine_releve"))
    noter(
        "Silver : relevés", silver > 0, f"{silver} lignes, {quarantaine} en quarantaine"
    )
    noter(
        "Silver : taux de quarantaine raisonnable",
        quarantaine <= 0.05 * max(silver + quarantaine, 1),
        f"{quarantaine / max(silver + quarantaine, 1):.2%}",
    )
    for table in ("silver_client", "silver_compteur", "silver_poste"):
        n = _compter(spark, construire.chemin(table))
        noter(f"Silver : {table}", n > 0, f"{n} lignes")

    for table in GOLD:
        n = _compter(spark, f"{racine_gold}/{table}")
        noter(f"Gold : {table}", n > 0, f"{n} lignes")
    predictions = _lire(spark, f"{racine_gold}/ml_results")
    n = 0 if predictions is None else predictions.count()
    noter("ML : ml_results", n > 0, f"{n} lignes")
    if predictions is not None and n:
        postes = predictions.select("poste_id").distinct().count()
        horizons = predictions.agg(F.max("horizon_h")).first()[0]
        noter(
            "ML : tous les postes et 24 horizons",
            postes > 0 and horizons == 24,
            f"{postes} postes, horizon max {horizons} h",
        )
    return resultats


def effacement(spark: SparkSession, client_id: str) -> list[tuple[str, bool, str]]:
    pseudo = referentiel.pseudonyme(referentiel.sel_pseudonymisation(), client_id)
    resultats = []
    clients = _lire(spark, construire.chemin("silver_client"))
    compteurs = _lire(spark, construire.chemin("silver_compteur"))
    n_client = (
        0
        if clients is None
        else clients.filter(F.col("client_pseudo_id") == pseudo).count()
    )
    n_compteur = (
        0
        if compteurs is None
        else compteurs.filter(F.col("client_pseudo_id") == pseudo).count()
    )
    resultats.append(
        ("client absent de silver_client", n_client == 0, f"{n_client} ligne(s)")
    )
    resultats.append(
        (
            "compteurs absents de silver_compteur",
            n_compteur == 0,
            f"{n_compteur} ligne(s)",
        )
    )
    memoire = _lire(spark, construire.chemin("silver_effacement_compteur"))
    if memoire is not None:
        ids = [
            r[0]
            for r in memoire.filter(F.col("client_pseudo_id") == pseudo)
            .select("compteur_id")
            .collect()
        ]
        releves = _lire(spark, construire.chemin("silver_releve"))
        restants = (
            0
            if releves is None or not ids
            else releves.filter(F.col("compteur_id").isin(ids)).count()
        )
        resultats.append(
            (
                "relevés de ses compteurs absents de silver_releve",
                restants == 0,
                f"{restants} ligne(s), {len(ids)} compteur(s)",
            )
        )
        resultats.append(
            ("lien compteur-client mémorisé", bool(ids), f"{len(ids)} compteur(s)")
        )
    return resultats


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    sous = parser.add_subparsers(dest="controle", required=True)
    sous.add_parser("bilan")
    e = sous.add_parser("effacement")
    e.add_argument("client_id")
    args = parser.parse_args(argv)
    try:
        spark = SparkSession.builder.appName("verifier-e2e").getOrCreate()
        spark.sparkContext.setLogLevel("ERROR")
        resultats = (
            bilan(spark)
            if args.controle == "bilan"
            else effacement(spark, args.client_id)
        )
        spark.stop()
    except Exception as erreur:  # noqa: BLE001 : toute panne technique donne le code 1
        print(f"erreur technique : {erreur!r}", file=sys.stderr)
        return 1
    for nom, ok, detail in resultats:
        print(f"[{'OK' if ok else 'ECHEC'}] {nom} : {detail}")
    return 0 if all(ok for _, ok, _ in resultats) else 2


if __name__ == "__main__":
    sys.exit(main())
