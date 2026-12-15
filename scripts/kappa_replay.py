"""Rejeu Kappa : reconstruire Bronze puis Silver en relisant le journal Kafka.

    python -m scripts.kappa_replay                                  # essai sans risque (bac à sable)
    python -m scripts.kappa_replay --regle PAS_IMPUTABLES_MAX=8     # effet d'un correctif de règle
    python -m scripts.kappa_replay --cible production               # reconstruit les vraies tables

À lancer dans le conteneur Spark (profils `base` et `lac`). Kafka garde tout (`retention.ms=-1`) et
Bronze comme Silver s'écrivent de façon idempotente : relire le journal redonne les mêmes tables.

Deux cibles :
- `bac` (défaut) : rejoue Kafka depuis le début dans des tables jetables (`s3a://lake/rejeu/`), sans
  toucher à la production, puis compare. C'est la preuve que les tables se reconstruisent depuis le journal.
- `production` : relit Kafka avec un nouveau point de reprise, puis recalcule Silver sur toute la période
  (`--date-debut`, `--date-fin` pour la limiter). À lancer après un correctif de règle ; la Gold de B se
  recalcule ensuite (DAG `rejeu_kappa`).

`--regle NOM=VALEUR` change une règle de nettoyage (voir `lakehouse/silver/releves.py`) le temps du
rejeu, pour montrer l'effet d'un correctif.

Indicateurs avant et après : lignes et somme de contrôle de chaque table, rejets par motif. Codes de retour :
0 résultats identiques (ou différences attendues, car une règle a été changée), 1 erreur technique,
2 résultats différents sans correctif : le pipeline n'est pas reproductible.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse import metriques
from lakehouse.bronze import ingerer
from lakehouse.bronze import tables as bronze
from lakehouse.silver import construire, effacement, releves

REGLES = (
    "PAS_IMPUTABLES_MAX",
    "TOLERANCE_PLANCHER_KW",
    "TOLERANCE_RELATIVE",
    "PUISSANCE_MAX_KW",
    "TENSION_MIN_V",
    "TENSION_MAX_V",
)
RACINE_BAC = "s3a://lake/rejeu"
TABLES_SILVER = [
    "silver_poste",
    "silver_client",
    "silver_compteur",
    "silver_intervention",
]


def appliquer_regles(regles: dict[str, float]) -> None:
    for nom, valeur in regles.items():
        if nom not in REGLES:
            raise ValueError(
                f"règle inconnue : {nom} (règles modifiables : {', '.join(REGLES)})"
            )
        setattr(releves, nom, type(getattr(releves, nom))(valeur))


def lire_regles(textes: list[str]) -> dict[str, float]:
    regles = {}
    for texte in textes:
        nom, _, valeur = texte.partition("=")
        if not valeur:
            raise ValueError(f"règle mal écrite : {texte!r} (attendu NOM=VALEUR)")
        regles[nom.strip()] = float(valeur)
    return regles


def somme_de_controle(df: DataFrame, colonnes: list[str]) -> int:
    """Somme des CRC32 des lignes : ne dépend pas de l'ordre des lignes ni de leur répartition."""
    ligne = F.concat_ws("|", *[F.col(c).cast("string") for c in colonnes])
    return df.agg(F.coalesce(F.sum(F.crc32(ligne).cast("long")), F.lit(0))).first()[0]


def _delta(spark: SparkSession, chemin: str) -> DataFrame | None:
    from delta.tables import DeltaTable

    return (
        spark.read.format("delta").load(chemin)
        if DeltaTable.isDeltaTable(spark, chemin)
        else None
    )


def indicateurs(
    spark: SparkSession,
    racine_bronze: str,
    racine_silver: str,
    debut: str | None,
    fin: str | None,
) -> dict[str, int]:
    """Lignes et sommes de contrôle de Bronze et de Silver, à plat (`table.indicateur` -> valeur)."""
    res: dict[str, int] = {}
    for table in bronze.toutes_les_tables():
        df = _delta(spark, f"{racine_bronze}/{table}")
        if df is None:
            res[f"{table}.lignes"] = res[f"{table}.somme"] = 0
            continue
        res[f"{table}.lignes"] = df.count()
        res[f"{table}.somme"] = somme_de_controle(
            df, ["_kafka_partition", "_kafka_offset", "valeur_brute"]
        )

    def fenetre(df: DataFrame, colonne: str) -> DataFrame:
        if debut:
            df = df.filter(F.col(colonne) >= F.lit(debut).cast("timestamp"))
        if fin:
            df = df.filter(F.col(colonne) < F.lit(fin).cast("timestamp"))
        return df

    silver = _delta(spark, f"{racine_silver}/silver_releve")
    if silver is not None:
        silver = fenetre(silver, "mesure_ts")
        cols = [
            "compteur_id",
            "mesure_ts",
            "index_kwh",
            "puissance_kw",
            "tension_v",
            "est_impute",
        ]
        res["silver_releve.lignes"] = silver.count()
        res["silver_releve.imputes"] = silver.filter("est_impute").count()
        res["silver_releve.somme"] = somme_de_controle(
            silver.select(
                "compteur_id",
                F.col("mesure_ts").cast("long").alias("mesure_ts"),
                F.round("index_kwh", 3).alias("index_kwh"),
                F.round("puissance_kw", 3).alias("puissance_kw"),
                F.round("tension_v", 1).alias("tension_v"),
                "est_impute",
            ),
            cols,
        )
    quarantaine = _delta(spark, f"{racine_silver}/silver_quarantaine_releve")
    if quarantaine is not None:
        quarantaine = fenetre(quarantaine, "ref_ts")
        res["silver_quarantaine_releve.lignes"] = quarantaine.count()
        for r in quarantaine.groupBy("motif").count().collect():
            res[f"silver_quarantaine_releve.{r['motif']}"] = r["count"]
    for table in TABLES_SILVER:
        df = _delta(spark, f"{racine_silver}/{table}")
        if df is not None:
            res[f"{table}.lignes"] = df.count()
            res[f"{table}.somme"] = somme_de_controle(df, sorted(df.columns))
    return res


def comparer(avant: dict[str, int], apres: dict[str, int]) -> list[dict]:
    lignes = []
    for cle in sorted(set(avant) | set(apres)):
        a, b = avant.get(cle, 0), apres.get(cle, 0)
        lignes.append({"indicateur": cle, "avant": a, "apres": b, "identique": a == b})
    return lignes


def _supprimer(spark: SparkSession, chemin: str) -> None:
    jvm = spark._jvm
    uri = jvm.java.net.URI(chemin)
    systeme = jvm.org.apache.hadoop.fs.FileSystem.get(
        uri, spark._jsc.hadoopConfiguration()
    )
    systeme.delete(jvm.org.apache.hadoop.fs.Path(chemin), True)


def _copier_liste_effacement(
    spark: SparkSession, racine_prod: str, racine_bac: str
) -> None:
    """Le bac applique le droit à l'effacement comme la production."""
    for table in (effacement.TABLE_LISTE, effacement.TABLE_COMPTEURS):
        df = _delta(spark, f"{racine_prod}/{table}")
        if df is not None:
            df.write.format("delta").mode("overwrite").save(f"{racine_bac}/{table}")


def _relire_kafka(spark: SparkSession, checkpoint: str, base: str | None) -> None:
    requete = ingerer.demarrer(
        spark, os.environ["KAFKA_BOOTSTRAP_SERVERS"], checkpoint, "une-fois", base=base
    )
    requete.awaitTermination()


def rejouer(
    spark: SparkSession,
    cible: str,
    debut: str | None,
    fin: str | None,
    regles: dict[str, float],
) -> dict:
    horodatage = datetime.now(UTC).strftime("%Y%m%d%H%M%S")
    prod_bronze, prod_silver = bronze.racine(), construire.racine()
    avant = indicateurs(spark, prod_bronze, prod_silver, debut, fin)
    appliquer_regles(regles)

    if cible == "bac":
        racine_bronze, racine_silver = f"{RACINE_BAC}/bronze", f"{RACINE_BAC}/silver"
        _supprimer(spark, RACINE_BAC)
        _copier_liste_effacement(spark, prod_silver, racine_silver)
    else:
        racine_bronze, racine_silver = prod_bronze, prod_silver
    os.environ["BRONZE_ROOT"], os.environ["SILVER_ROOT"] = racine_bronze, racine_silver
    try:
        print(
            f"1/2 Bronze : relecture de Kafka depuis le début vers {racine_bronze}",
            flush=True,
        )
        _relire_kafka(
            spark, f"s3a://lake/_checkpoints/rejeu-{horodatage}", racine_bronze
        )
        print(f"2/2 Silver : recalcul vers {racine_silver}", flush=True)
        _, effaces = construire.construire_referentiel(spark)
        construire.construire_releves(spark, debut, fin, "replay", 3, effaces)
        apres = indicateurs(spark, racine_bronze, racine_silver, debut, fin)
    finally:
        os.environ["BRONZE_ROOT"], os.environ["SILVER_ROOT"] = prod_bronze, prod_silver
    return {
        "cible": cible,
        "regles": regles,
        "debut": debut,
        "fin": fin,
        "comparaison": comparer(avant, apres),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--cible", choices=["bac", "production"], default="bac")
    parser.add_argument(
        "--date-debut", help="ISO 8601, UTC (limite Silver et la comparaison)"
    )
    parser.add_argument("--date-fin", help="ISO 8601, UTC, exclue")
    parser.add_argument(
        "--regle",
        action="append",
        default=[],
        metavar="NOM=VALEUR",
        help=f"change une règle de Silver pour ce rejeu ({', '.join(REGLES)})",
    )
    args = parser.parse_args(argv)
    try:
        regles = lire_regles(args.regle)
        spark = SparkSession.builder.appName("rejeu-kappa").getOrCreate()
        spark.sparkContext.setLogLevel("ERROR")
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        debut = (
            datetime.fromisoformat(args.date_debut).isoformat(sep=" ")
            if args.date_debut
            else None
        )
        fin = (
            datetime.fromisoformat(args.date_fin).isoformat(sep=" ")
            if args.date_fin
            else None
        )
        bilan = rejouer(spark, args.cible, debut, fin, regles)
        spark.stop()
    except Exception as erreur:  # noqa: BLE001 : toute panne technique donne le code 1
        print(f"erreur technique : {erreur!r}", file=sys.stderr)
        return 1

    ecarts = [c for c in bilan["comparaison"] if not c["identique"]]
    print(f"\n{'indicateur':48} {'avant':>14} {'après':>14}")
    for c in bilan["comparaison"]:
        marque = "" if c["identique"] else "  <- différent"
        print(f"{c['indicateur']:48} {c['avant']:>14} {c['apres']:>14}{marque}")
    attendu = bool(regles)
    if not ecarts:
        verdict, code = "reproductible : les tables rejouées sont identiques", 0
    elif attendu:
        verdict, code = (
            f"{len(ecarts)} écart(s), attendus : une règle a été changée ({regles})",
            0,
        )
    else:
        verdict, code = (
            f"{len(ecarts)} écart(s) sans correctif : le rejeu n'est pas reproductible",
            2,
        )
    print(f"\n[{'OK' if code == 0 else 'ECHEC'}] {verdict}")

    dossier = Path(os.environ.get("REJEU_DIR", "/work/data/rejeu"))
    dossier.mkdir(parents=True, exist_ok=True)
    (dossier / f"{datetime.now(UTC):%Y%m%d-%H%M%S}-{args.cible}.json").write_text(
        json.dumps({**bilan, "verdict": verdict, "code": code}, indent=2, default=str),
        encoding="utf-8",
    )
    metriques.pousser(
        "rejeu_kappa",
        [
            (
                "smartgrid_rejeu_derniere_execution_timestamp_seconds",
                time.time(),
                {"cible": args.cible},
            ),
            ("smartgrid_rejeu_ecarts", len(ecarts), {"cible": args.cible}),
        ],
    )
    return code


if __name__ == "__main__":
    sys.exit(main())
