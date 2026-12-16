"""Point d'entrée de la phase 5 : construit la Gold et le cube, les contrôle, puis les écrit.

Exemples :
    python -m analytics.build --source mock                      # tout en mémoire, affichage console
    python -m analytics.build --source silver --sortie delta \\
        --date-debut "2026-12-01 00:00:00" --date-fin "2026-12-02 00:00:00"

Codes de retour (CLAUDE.md § 4.2) : 0 succès, 1 erreur technique, 2 contrôle en échec.
"""

from __future__ import annotations

import argparse
import logging
import os
import sys

from pyspark.sql import DataFrame, SparkSession

from analytics.config import ParametresGold
from analytics.cube.requetes import executer_requetes_types
from analytics.gold.controles import ResultatControle, controler, controler_cube
from analytics.gold.pipeline import DATE_MAX, DATE_MIN, construire_cube, construire_gold
from analytics.spark import obtenir_spark

LOG = logging.getLogger("analytics.build")

# Tables écrites et prédicat de remplacement partiel (None = remplacement complet).
TABLES_PERSISTEES = {
    "gold_dim_poste": None,
    "gold_dim_temps": "heure_ts",
    "gold_fact_conso_horaire": "heure_ts",
    "gold_fact_charge_poste_horaire": "heure_ts",
    "gold_fact_surcharge": "debut_ts",
    "gold_profil_conso_client": None,  # recalculé sur la fenêtre (limite connue, voir phase 5)
}


def _arguments(argv: list[str] | None) -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Construit les tables gold_* et le cube gold_cube_charge."
    )
    p.add_argument(
        "--source",
        choices=("mock", "silver"),
        default="mock",
        help="mock : données simulées en mémoire ; silver : tables silver_* du catalogue",
    )
    p.add_argument(
        "--date-debut", help="début de fenêtre inclus, UTC, aligné sur l'heure"
    )
    p.add_argument("--date-fin", help="fin de fenêtre exclue, UTC, alignée sur l'heure")
    p.add_argument("--sortie", choices=("console", "delta"), default="console")
    p.add_argument(
        "--chemin-silver",
        default=os.environ.get("SMARTGRID_CHEMIN_SILVER"),
        help="dossier des tables silver_* en Delta, par exemple s3a://lake/silver "
        "(défaut : SMARTGRID_CHEMIN_SILVER ; sinon : tables du catalogue)",
    )
    p.add_argument(
        "--chemin-delta",
        help="dossier racine des tables Delta (sinon : tables du catalogue)",
    )
    p.add_argument(
        "--seuil-surcharge", type=float, default=ParametresGold.seuil_surcharge_pct
    )
    p.add_argument(
        "--seuil-alerte", type=float, default=ParametresGold.seuil_alerte_pct
    )
    p.add_argument(
        "--facteur-puissance", type=float, default=ParametresGold.facteur_puissance
    )
    p.add_argument("--mock-jours", type=int, default=14)
    p.add_argument("--mock-compteurs-par-poste", type=int, default=20)
    return p.parse_args(argv)


def _table_existe(spark: SparkSession, nom: str, chemin: str | None) -> bool:
    if chemin:
        from delta.tables import DeltaTable

        return DeltaTable.isDeltaTable(spark, f"{chemin}/{nom}")
    return spark.catalog.tableExists(nom)


def _ecrire(
    spark: SparkSession,
    df: DataFrame,
    nom: str,
    chemin: str | None,
    colonne_fenetre: str | None,
    debut: str,
    fin: str,
) -> None:
    ecriture = df.write.format("delta").mode("overwrite")
    if colonne_fenetre and _table_existe(spark, nom, chemin):
        # Remplacement de la seule fenêtre recalculée : rejouer la même fenêtre est idempotent (Kappa).
        ecriture = ecriture.option(
            "replaceWhere",
            f"{colonne_fenetre} >= date_trunc('HOUR', TIMESTAMP '{debut}') "
            f"AND {colonne_fenetre} < TIMESTAMP '{fin}'",
        )
    if chemin:
        ecriture.save(f"{chemin}/{nom}")
    else:
        ecriture.saveAsTable(nom)
    LOG.info("écrit : %s", nom)


def _relire(spark: SparkSession, nom: str, chemin: str | None) -> None:
    df = (
        spark.read.format("delta").load(f"{chemin}/{nom}")
        if chemin
        else spark.read.table(nom)
    )
    df.createOrReplaceTempView(nom)


# Tables Silver lues par la Gold (C-04).
TABLES_SILVER = ("silver_releve", "silver_compteur", "silver_client", "silver_poste")


def enregistrer_silver(spark: SparkSession, chemin: str) -> None:
    """Expose les tables Delta `{chemin}/silver_*` sous leur nom, en vues temporaires."""
    racine = chemin.rstrip("/")
    for nom in TABLES_SILVER:
        spark.read.format("delta").load(f"{racine}/{nom}").createOrReplaceTempView(nom)
    LOG.info("source : Silver de A lue dans %s", racine)


def _verifier_tzdata(spark: SparkSession, fuseau: str) -> None:
    """Avertit si la JVM ignore le passage du Maroc à UTC+0 (20/09/2026, tzdata 2026c)."""
    if fuseau != "Africa/Casablanca":
        return
    heure = spark.sql(
        "SELECT hour(from_utc_timestamp(TIMESTAMP '2026-11-23 12:00:00', 'Africa/Casablanca'))"
    ).first()[0]
    if heure != 12:
        LOG.warning(
            "tzdata de la JVM antérieure à 2026c : heures locales et tranches décalées d'1 h"
        )


def _afficher_controles(resultats: list[ResultatControle]) -> bool:
    for r in resultats:
        LOG.log(
            logging.INFO if r.ok else logging.ERROR,
            "[%s] %s : %s",
            "OK" if r.ok else "ÉCHEC",
            r.nom,
            r.detail,
        )
    return all(r.ok for r in resultats)


def executer(argv: list[str] | None = None) -> int:
    args = _arguments(argv)
    params = ParametresGold(
        seuil_surcharge_pct=args.seuil_surcharge,
        seuil_alerte_pct=args.seuil_alerte,
        facteur_puissance=args.facteur_puissance,
    )
    debut, fin = args.date_debut or DATE_MIN, args.date_fin or DATE_MAX

    delta = args.sortie == "delta" or bool(
        args.chemin_silver and args.source == "silver"
    )
    spark = obtenir_spark("gold", delta=delta)
    _verifier_tzdata(spark, params.fuseau)
    if args.source == "mock":
        from analytics.mocks.generer import ConfigMock, enregistrer_vues

        enregistrer_vues(
            spark,
            ConfigMock(
                jours=args.mock_jours,
                compteurs_par_poste=args.mock_compteurs_par_poste,
                facteur_puissance=params.facteur_puissance,
            ),
        )
        LOG.info("source : mocks conformes aux brouillons C-02, C-03, C-04")
    elif args.chemin_silver:
        enregistrer_silver(spark, args.chemin_silver)

    gold = construire_gold(spark, params, args.date_debut, args.date_fin)
    ok = _afficher_controles(controler(spark, debut, fin, params.pas_min / 60))

    if args.sortie == "delta":
        for nom, colonne in TABLES_PERSISTEES.items():
            _ecrire(spark, gold[nom], nom, args.chemin_delta, colonne, debut, fin)
        # Le cube est recalculé sur TOUT l'historique persisté, pas seulement sur la fenêtre.
        for nom in TABLES_PERSISTEES:
            _relire(spark, nom, args.chemin_delta)
        cube = construire_cube(spark, params)
        ok = _afficher_controles(controler_cube(spark)) and ok
        _ecrire(spark, cube, "gold_cube_charge", args.chemin_delta, None, debut, fin)
    else:
        construire_cube(spark, params)
        ok = _afficher_controles(controler_cube(spark)) and ok
        for nom in [*TABLES_PERSISTEES, "gold_cube_charge"]:
            LOG.info("%-32s %8d lignes", nom, spark.table(nom).count())
        for nom, df in executer_requetes_types(spark).items():
            print(f"\n=== {nom} ===")
            df.show(10, truncate=False)

    return 0 if ok else 2


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO, format="%(levelname)s %(name)s : %(message)s"
    )
    try:
        return executer(argv)
    except Exception:  # tout échec technique donne le code 1 pour Airflow
        LOG.exception("échec technique de la construction Gold")
        return 1


if __name__ == "__main__":
    sys.exit(main())
