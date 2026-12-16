"""Bronze vers Silver : relevés nettoyés, référentiel pseudonymisé, quarantaine, contrôles qualité.

    python -m lakehouse.silver.construire                       # incrémental : les 3 derniers jours de Bronze
    python -m lakehouse.silver.construire --mode replay         # tout l'historique de Bronze
    python -m lakehouse.silver.construire --date-debut 2026-11-30 --date-fin 2026-12-01

À lancer dans le conteneur Spark. Arguments communs à tous les jobs (C-05) : `--date-debut`,
`--date-fin` (ISO 8601, UTC, fin exclue) et `--mode {incremental,replay}`.

La fenêtre est réécrite en entier (`replaceWhere`) : rejouer une fenêtre donne le même résultat,
et un relevé arrivé en retard est pris en compte tant que son `mesure_ts` est dans la fenêtre.
Au-delà de `--jours` jours (3 par défaut), un relevé très tardif n'est vu qu'en `replay`.

Codes de retour : 0 succès, 1 erreur technique, 2 contrôle qualité en échec.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse import metriques
from lakehouse.bronze import tables as bronze
from quality import controles

from . import effacement, referentiel, releves

RACINE_DEFAUT = "s3a://lake/silver"
MARGE = timedelta(
    hours=1
)  # contexte lu de part et d'autre de la fenêtre (voisins, trous courts)
TAUX_REJET_MAX = 0.05


def racine() -> str:
    return os.environ.get("SILVER_ROOT", RACINE_DEFAUT).rstrip("/")


def chemin(table: str) -> str:
    return f"{racine()}/{table}"


def _ecrire_complet(df: DataFrame, table: str) -> int:
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
        chemin(table)
    )
    return df.sparkSession.read.format("delta").load(chemin(table)).count()


def _ecrire_fenetre(
    df: DataFrame, table: str, colonne: str, debut: datetime, fin: datetime
) -> int:
    """Remplace les lignes de la fenêtre [debut, fin[ de la table, sans toucher au reste."""
    from delta.tables import DeltaTable

    spark = df.sparkSession
    predicat = (
        f"{colonne} >= TIMESTAMP '{debut:%Y-%m-%d %H:%M:%S}' "
        f"AND {colonne} < TIMESTAMP '{fin:%Y-%m-%d %H:%M:%S}'"
    )
    dedans = df.filter(predicat)
    nombre = dedans.count()
    if DeltaTable.isDeltaTable(spark, chemin(table)):
        (
            dedans.write.format("delta")
            .mode("overwrite")
            .option("replaceWhere", predicat)
            .save(chemin(table))
        )
    else:
        dedans.write.format("delta").save(chemin(table))
    return nombre


def _lire_bronze(spark: SparkSession, table: str) -> DataFrame | None:
    from delta.tables import DeltaTable

    cible = bronze.chemin(table)
    if not DeltaTable.isDeltaTable(spark, cible):
        return None
    return spark.read.format("delta").load(cible)


def construire_referentiel(spark: SparkSession) -> tuple[dict[str, int], DataFrame]:
    """Écrit le référentiel Silver sans les clients effacés. Rend les lignes écrites et les
    compteurs à écarter des relevés (voir `effacement.py`)."""
    sel = referentiel.sel_pseudonymisation()
    etats = {}
    for entite in referentiel.CLES:
        cdc = _lire_bronze(spark, bronze.table_cdc(entite))
        if cdc is None:
            raise RuntimeError(
                f"Bronze vide : {bronze.table_cdc(entite)} (lancer l'ingestion)"
            )
        etats[entite] = referentiel.etat_courant(cdc, entite).cache()

    liste = effacement.lire_liste(spark, chemin(effacement.TABLE_LISTE))
    compteurs = referentiel.silver_compteur(etats["compteur"], etats["contrat"], sel)
    effaces = effacement.compteurs_a_ecarter(
        spark, compteurs, liste, chemin(effacement.TABLE_COMPTEURS)
    )
    sorties = {
        "silver_poste": referentiel.silver_poste(etats["poste"]),
        "silver_client": effacement.ecarter_clients(
            referentiel.silver_client(etats["client"], sel), liste
        ),
        "silver_compteur": effacement.ecarter_du_referentiel(compteurs, liste, effaces),
        "silver_intervention": effacement.ecarter_compteurs_sans_periode(
            referentiel.silver_intervention(etats["intervention"]), effaces
        ),
    }
    return {table: _ecrire_complet(df, table) for table, df in sorties.items()}, effaces


def _fenetre(
    brut: DataFrame, debut: str | None, fin: str | None, mode: str, jours: int
) -> tuple[datetime, datetime]:
    pas = timedelta(minutes=releves.PAS_MINUTES)
    bornes = brut.agg(F.min("_ref_ts"), F.max("_ref_ts")).first()
    if bornes[0] is None:
        raise RuntimeError("Bronze ne contient aucun relevé (lancer l'ingestion)")
    plus_petit, plus_grand = (b.replace(tzinfo=UTC) for b in bornes)
    fin_defaut = plus_grand + pas
    debut_defaut = (
        plus_petit
        if mode == "replay"
        else max(
            plus_petit,
            (fin_defaut - timedelta(days=jours)).replace(
                minute=0, second=0, microsecond=0
            ),
        )
    )

    def lire(texte: str | None, defaut: datetime) -> datetime:
        if texte is None:
            return defaut
        return datetime.fromisoformat(texte).replace(tzinfo=UTC)

    return lire(debut, debut_defaut), lire(fin, fin_defaut)


def construire_releves(
    spark: SparkSession,
    debut: str | None,
    fin: str | None,
    mode: str,
    jours: int,
    effaces: DataFrame | None = None,
) -> dict:
    lignes = _lire_bronze(spark, bronze.TABLE_RELEVE)
    if lignes is None:
        raise RuntimeError(f"Bronze vide : {bronze.TABLE_RELEVE} (lancer l'ingestion)")
    lignes = lignes.withColumn("_ref_ts", F.coalesce("mesure_ts", "_kafka_ts"))
    d, f = _fenetre(lignes, debut, fin, mode, jours)

    marge = F.col("_ref_ts").between(
        F.lit(d - MARGE).cast("timestamp"), F.lit(f + MARGE).cast("timestamp")
    )
    lus = lignes.filter(marge).drop("_ref_ts")
    if effaces is not None:
        lus = effacement.ecarter_compteurs(lus, effaces, "mesure_ts")
    valides, rejets = releves.classer(lus)
    silver = releves.imputer(valides)

    rejets = rejets.withColumn(
        "ref_ts", F.coalesce("mesure_ts", "_kafka_ts")
    ).withColumn("quarantaine_ts", F.current_timestamp())
    en_fenetre = F.col("ref_ts").between(
        F.lit(d).cast("timestamp"),
        F.lit(f - timedelta(microseconds=1)).cast("timestamp"),
    )
    lus_fenetre = lus.filter(
        F.coalesce("mesure_ts", "_kafka_ts").between(
            F.lit(d).cast("timestamp"),
            F.lit(f - timedelta(microseconds=1)).cast("timestamp"),
        )
    ).count()
    ecrits = _ecrire_fenetre(silver, "silver_releve", "mesure_ts", d, f)
    rejetes = _ecrire_fenetre(
        rejets.filter(en_fenetre), "silver_quarantaine_releve", "ref_ts", d, f
    )
    motifs = {
        r["motif"]: r["n"]
        for r in rejets.filter(en_fenetre)
        .groupBy("motif")
        .agg(F.count("*").alias("n"))
        .collect()
    }
    imputes = silver.filter(
        F.col("est_impute")
        & F.col("mesure_ts").between(
            F.lit(d).cast("timestamp"),
            F.lit(f - timedelta(microseconds=1)).cast("timestamp"),
        )
    ).count()
    return {
        "debut": d.isoformat(),
        "fin": f.isoformat(),
        "lignes_bronze": lus_fenetre,
        "silver_releve": ecrits,
        "quarantaine": rejetes,
        "imputes": imputes,
        "motifs": motifs,
    }


def publier_metriques(spark: SparkSession, bilan: dict, rapport: dict | None) -> bool:
    """Pousse les mesures de ce calcul au Pushgateway (voir `lakehouse/metriques.py`)."""
    mesures = [
        ("smartgrid_silver_derniere_execution_timestamp_seconds", time.time(), {}),
        ("smartgrid_silver_fenetre_taux_rejet", bilan["taux_rejet"], {}),
        ("smartgrid_silver_fenetre_imputes", bilan["imputes"], {}),
    ]
    for motif, n in bilan["motifs"].items():
        mesures.append(("smartgrid_silver_fenetre_rejets", n, {"motif": motif}))
    for table in [*controles.TABLES, "silver_quarantaine_releve"]:
        total = spark.read.format("delta").load(chemin(table)).count()
        mesures.append(("smartgrid_silver_lignes", total, {"table": table}))
    ok = metriques.pousser("silver", mesures)
    if rapport:  # même groupe que `quality.executer`, qui publie les mêmes suites
        ok &= metriques.pousser(
            "silver_qualite",
            [
                ("smartgrid_silver_controle_succes", int(d["succes"]), {"suite": suite})
                for suite, d in rapport.items()
            ],
        )
    return ok


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument(
        "--mode", choices=["incremental", "replay"], default="incremental"
    )
    parser.add_argument("--date-debut", help="ISO 8601, UTC")
    parser.add_argument("--date-fin", help="ISO 8601, UTC, exclue")
    parser.add_argument(
        "--jours", type=int, default=3, help="fenêtre incrémentale, en jours"
    )
    parser.add_argument(
        "--sans-controle", action="store_true", help="ne lance pas Great Expectations"
    )
    args = parser.parse_args(argv)
    try:
        spark = SparkSession.builder.appName("silver").getOrCreate()
        spark.sparkContext.setLogLevel("ERROR")
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        reference, effaces = construire_referentiel(spark)
        bilan = construire_releves(
            spark, args.date_debut, args.date_fin, args.mode, args.jours, effaces
        )
        bilan["referentiel"] = reference
        taux = bilan["quarantaine"] / max(bilan["lignes_bronze"], 1)
        bilan["taux_rejet"] = round(taux, 5)
        print(json.dumps(bilan, indent=2, default=str))
        if args.sans_controle:
            publier_metriques(spark, bilan, None)
            spark.stop()
            return 0
        rapport = controles.controler(
            {
                nom: spark.read.format("delta").load(chemin(nom))
                for nom in controles.TABLES
            },
            Path(os.environ.get("QUALITE_DIR", "/work/data/qualite")),
        )
        rapport["taux_rejet"] = {
            "valeur": bilan["taux_rejet"],
            "seuil": TAUX_REJET_MAX,
            "succes": taux <= TAUX_REJET_MAX,
        }
        publier_metriques(spark, bilan, rapport)
        spark.stop()
    except Exception as erreur:  # noqa: BLE001 : toute panne technique donne le code 1
        print(f"erreur technique : {erreur!r}", file=sys.stderr)
        return 1
    ok = True
    for nom, detail in rapport.items():
        succes = detail["succes"]
        ok &= succes
        echecs = detail.get("echecs", [])
        print(
            f"[{'OK' if succes else 'ECHEC'}] {nom}"
            + (f" : {echecs}" if echecs else "")
        )
    return 0 if ok else 2


if __name__ == "__main__":
    sys.exit(main())
