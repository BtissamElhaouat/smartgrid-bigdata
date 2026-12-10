"""Point d'entrée de la phase 6 : entraînement et/ou scoring de la prévision de charge.

Exemples :
    python -m ml.pipeline --source mock --backtest-jours 3          # tout en mémoire
    python -m ml.pipeline --source gold --etape entrainement         # sur les tables gold_*
    python -m ml.pipeline --source gold --etape scoring --sortie delta

Codes de retour (CLAUDE.md § 4.2) : 0 succès, 1 erreur technique, 2 données insuffisantes.
"""

from __future__ import annotations

import argparse
import logging
import sys

from pyspark.sql import DataFrame, SparkSession

from analytics.spark import obtenir_spark
from ml.config import ParametresML
from ml.entrainement import entrainer
from ml.scoring import COLONNES_ML_RESULTS, instants_scoring, scorer
from ml.suivi import charger_production, configurer_mlflow

LOG = logging.getLogger("ml.pipeline")
TABLES_GOLD = (
    "gold_dim_poste",
    "gold_fact_charge_poste_horaire",
    "gold_fact_conso_horaire",
)


def _arguments(argv: list[str] | None) -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Prévision de charge à 24 h par poste et détection de surcharge."
    )
    p.add_argument(
        "--source",
        choices=("mock", "gold"),
        default="mock",
        help="mock : Gold construite en mémoire sur les mocks ; gold : tables gold_* existantes",
    )
    p.add_argument(
        "--etape", choices=("tout", "entrainement", "scoring"), default="tout"
    )
    p.add_argument(
        "--scoring-ts",
        help="instant de scoring UTC (défaut : heure suivant la dernière observée)",
    )
    p.add_argument(
        "--backtest-jours",
        type=int,
        default=0,
        help="ajoute N scorings aux mêmes heures des jours précédents (prévision contre réel)",
    )
    p.add_argument("--sortie", choices=("console", "delta"), default="console")
    p.add_argument(
        "--chemin-delta", help="dossier racine des tables Delta (sinon : catalogue)"
    )
    p.add_argument(
        "--sans-mlflow", action="store_true", help="n'écrit rien dans MLflow"
    )
    # 26 jours à partir du lundi 23/11 : le test (3 derniers jours) tombe en semaine.
    p.add_argument("--mock-jours", type=int, default=26)
    p.add_argument("--mock-compteurs-par-poste", type=int, default=20)
    return p.parse_args(argv)


def preparer_gold(spark: SparkSession, args: argparse.Namespace) -> None:
    """Rend disponibles les vues gold_* utilisées par les features."""
    if args.source == "mock":
        from analytics.gold.pipeline import construire_gold
        from analytics.mocks.generer import ConfigMock, enregistrer_vues

        # Deux postes sous-dimensionnés : assez de surcharges pour mesurer le rappel (R-04, R-08).
        enregistrer_vues(
            spark,
            ConfigMock(
                jours=args.mock_jours,
                compteurs_par_poste=args.mock_compteurs_par_poste,
                postes_sous_dimensionnes=(0, 3),
            ),
        )
        construire_gold(spark)
        LOG.info("Gold construite en mémoire sur les mocks (%d jours)", args.mock_jours)
        return
    for nom in TABLES_GOLD:
        df = (
            spark.read.format("delta").load(f"{args.chemin_delta}/{nom}")
            if args.chemin_delta
            else spark.read.table(nom)
        )
        df.createOrReplaceTempView(nom)


def _ecrire_resultats(
    spark: SparkSession, df: DataFrame, args: argparse.Namespace, instants: list[str]
) -> None:
    from delta.tables import DeltaTable

    ecriture = df.write.format("delta").mode("overwrite")
    existe = (
        DeltaTable.isDeltaTable(spark, f"{args.chemin_delta}/ml_results")
        if args.chemin_delta
        else spark.catalog.tableExists("ml_results")
    )
    if existe:
        # Rejouer les mêmes instants de scoring remplace leurs lignes : écriture idempotente.
        liste = ", ".join(f"TIMESTAMP '{t}'" for t in instants)
        ecriture = ecriture.option("replaceWhere", f"scoring_ts IN ({liste})")
    if args.chemin_delta:
        ecriture.save(f"{args.chemin_delta}/ml_results")
    else:
        ecriture.saveAsTable("ml_results")
    LOG.info("ml_results écrit (%d instant(s) de scoring)", len(instants))


def utilise_delta(args: argparse.Namespace) -> bool:
    """Delta est nécessaire pour écrire ml_results, mais aussi pour LIRE la Gold en Delta."""
    return args.sortie == "delta" or (args.source == "gold" and bool(args.chemin_delta))


def executer(argv: list[str] | None = None) -> int:
    args = _arguments(argv)
    params = ParametresML(etiquettes={"source": args.source})
    spark = obtenir_spark("ml", delta=utilise_delta(args))
    preparer_gold(spark, args)
    if not args.sans_mlflow:
        LOG.info("suivi MLflow : %s", configurer_mlflow(params.experience))

    modele = seuil = version = run_id = None
    if args.etape in ("tout", "entrainement"):
        try:
            res = entrainer(spark, params, suivre=not args.sans_mlflow)
        except ValueError as exc:
            LOG.error("%s", exc)
            return 2
        modele, seuil, run_id = res.modele, res.seuil_decision_pct, res.run_id
        version = res.version or "non-enregistre"
        print("\n=== Évaluation sur le jeu de test ===")
        for nom in (
            "mae_kw",
            "rmse_kw",
            "rappel_surcharge",
            "precision_surcharge",
            "surcharges_reelles",
        ):
            print(
                f"{nom:<22} modèle {res.metriques[f'test_{nom}']:>8.3f}   naïf {res.metriques[f'naif_test_{nom}']:>8.3f}"
            )
        print(
            f"seuil de décision retenu : {seuil:.0f} %  | promu : {res.promu}  | version : {version}"
        )
        print(
            "importance des features :",
            {k: round(v, 3) for k, v in list(res.importances.items())[:6]},
        )

    if args.etape in ("tout", "scoring"):
        if modele is None:
            modele, seuil, version, run_id = charger_production(params)
        instants = instants_scoring(spark, args.backtest_jours, args.scoring_ts)
        try:
            resultats = [
                scorer(spark, modele, seuil, t, params, version, run_id)
                for t in instants
            ]
        except ValueError as exc:
            LOG.error("%s", exc)
            return 2
        df = resultats[0]
        for autre in resultats[1:]:
            df = df.unionByName(autre)
        df = df.select(*COLONNES_ML_RESULTS)
        if args.sortie == "delta":
            _ecrire_resultats(spark, df, args, instants)
        else:
            df.createOrReplaceTempView("ml_results")
            print("\n=== ml_results : synthèse par instant de scoring ===")
            spark.sql(
                """
                SELECT CAST(scoring_ts AS STRING) AS scoring_ts, COUNT(*) AS lignes,
                       SUM(CAST(est_surcharge_prevue AS INT)) AS surcharges_prevues,
                       SUM(CAST(taux_charge_reel_pct >= 100 AS INT)) AS surcharges_reelles,
                       ROUND(AVG(abs(charge_prevue_kw - charge_reelle_kw)), 2) AS mae_kw
                FROM ml_results GROUP BY scoring_ts ORDER BY scoring_ts
                """
            ).show(truncate=False)
    return 0


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO, format="%(levelname)s %(name)s : %(message)s"
    )
    for bruyant in ("py4j", "mlflow", "alembic"):
        logging.getLogger(bruyant).setLevel(logging.WARNING)
    try:
        return executer(argv)
    except Exception:
        LOG.exception("échec technique de la phase ML")
        return 1


if __name__ == "__main__":
    sys.exit(main())
