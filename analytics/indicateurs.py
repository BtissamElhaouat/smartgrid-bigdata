"""Phase 10 : indicateurs de contrôle de la Gold, avant et après un rejeu Kappa.

    # avant le rejeu (ou après coup, par time travel : --instant "AAAA-MM-JJ hh:mm:ss", UTC)
    docker compose exec spark python -m analytics.indicateurs --sortie data/rejeu/gold_avant.json
    # après le rejeu (DAG rejeu_kappa) : compare et renvoie 2 si une table a changé
    docker compose exec spark python -m analytics.indicateurs \\
        --sortie data/rejeu/gold_apres.json --comparer-a data/rejeu/gold_avant.json

Pour chaque table Gold et `ml_results` : nombre de lignes et somme de contrôle (somme des
CRC32 des lignes, indépendante de l'ordre et de la répartition, comme le rejeu de A pour
Bronze et Silver), plus l'énergie totale pour les tables qui en portent. Les flottants sont arrondis à 6
décimales dans la somme de contrôle (bruit d'arrondi des sommes Spark).
Codes de retour : 0 succès (ou tables identiques), 1 erreur technique, 2 écart constaté.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
from pathlib import Path
from typing import Any

LOG = logging.getLogger("analytics.indicateurs")

TABLES = (
    "gold_dim_poste",
    "gold_dim_temps",
    "gold_fact_conso_horaire",
    "gold_fact_charge_poste_horaire",
    "gold_fact_surcharge",
    "gold_profil_conso_client",
    "gold_cube_charge",
    "ml_results",
)


# Décimales gardées dans la somme de contrôle pour les colonnes flottantes : une somme Spark
# en double dépend de l'ordre des additions, donc les derniers chiffres changent d'un calcul à
# l'autre (écart de l'ordre de 1e-9 kWh) sans que la donnée ait changé.
DECIMALES = 6


def indicateurs_table(df: Any, decimales: int = DECIMALES) -> dict[str, Any]:
    """Lignes, somme de contrôle et énergie (si la colonne `energie_kwh` existe)."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import DoubleType, FloatType

    flottantes = {
        f.name
        for f in df.schema.fields
        if isinstance(f.dataType, (DoubleType, FloatType))
    }

    def texte(c: str) -> Any:
        col = F.round(F.col(c), decimales) if c in flottantes else F.col(c)
        return F.coalesce(col.cast("string"), F.lit("∅"))

    colonnes = sorted(df.columns)
    ligne = F.concat_ws("|", *[texte(c) for c in colonnes])
    aggs = [
        F.count(F.lit(1)).alias("lignes"),
        F.coalesce(F.sum(F.crc32(ligne).cast("long")), F.lit(0)).alias(
            "somme_controle"
        ),
    ]
    if "energie_kwh" in df.columns:
        aggs.append(F.round(F.sum("energie_kwh"), 3).alias("energie_kwh"))
    resultat = df.agg(*aggs).first().asDict()
    return {
        k: (float(v) if k == "energie_kwh" and v is not None else v)
        for k, v in resultat.items()
    }


def comparer(avant: dict[str, dict], apres: dict[str, dict]) -> list[dict[str, Any]]:
    """Liste des tables dont un indicateur diffère (table absente d'un côté comprise)."""
    ecarts = []
    for table in sorted(set(avant) | set(apres)):
        a, b = avant.get(table), apres.get(table)
        if a != b:
            ecarts.append({"table": table, "avant": a, "apres": b})
    return ecarts


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument(
        "--chemin-delta",
        default=os.environ.get("SMARTGRID_CHEMIN_GOLD", "s3a://lake/gold"),
        help="racine Delta de la Gold et de ml_results",
    )
    parser.add_argument("--sortie", help="fichier JSON des indicateurs")
    parser.add_argument("--comparer-a", help="fichier JSON d'indicateurs de référence")
    parser.add_argument(
        "--instant",
        help="lire les tables telles qu'elles étaient à cet instant (time travel Delta, UTC)",
    )
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.INFO, format="%(levelname)s %(name)s : %(message)s"
    )

    try:
        from delta.tables import DeltaTable

        from analytics.spark import obtenir_spark

        spark = obtenir_spark("indicateurs-gold", delta=True)
        resultats: dict[str, dict] = {}
        for table in TABLES:
            chemin = f"{args.chemin_delta.rstrip('/')}/{table}"
            if not DeltaTable.isDeltaTable(spark, chemin):
                LOG.warning("%s absente", table)
                continue
            resultats[table] = indicateurs_table(
                spark.read.format("delta").load(chemin)
            )
            LOG.info("%s : %s", table, resultats[table])
        if args.sortie:
            Path(args.sortie).parent.mkdir(parents=True, exist_ok=True)
            Path(args.sortie).write_text(
                json.dumps(resultats, indent=2), encoding="utf-8"
            )
        reference = (
            json.loads(Path(args.comparer_a).read_text(encoding="utf-8"))
            if args.comparer_a
            else None
        )
    except Exception:
        LOG.exception("erreur technique")
        return 1

    if reference is None:
        return 0
    ecarts = comparer(reference, resultats)
    for e in ecarts:
        LOG.warning(
            "écart sur %s : avant %s, après %s", e["table"], e["avant"], e["apres"]
        )
    if ecarts:
        return 2
    LOG.info("%d tables identiques avant et après", len(resultats))
    return 0


if __name__ == "__main__":
    sys.exit(main())
