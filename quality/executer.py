"""Contrôles de qualité seuls, sans reconstruire Silver.

    python -m quality.executer

Valide les tables `silver_*` existantes avec Great Expectations (voir `quality/controles.py`).
Codes de retour : 0 tout est conforme, 1 erreur technique, 2 un contrôle échoue.
Arguments communs des jobs Airflow (C-05) : `--date-debut` et `--date-fin` sont acceptés et ignorés,
les contrôles portent sur toutes les tables Silver.
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession

from lakehouse import metriques
from lakehouse.silver import construire
from quality import controles


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--date-debut", help="ignoré (argument commun C-05)")
    parser.add_argument("--date-fin", help="ignoré (argument commun C-05)")
    parser.parse_args(argv)
    try:
        spark = SparkSession.builder.appName("qualite-silver").getOrCreate()
        spark.sparkContext.setLogLevel("ERROR")
        bilan = controles.controler(
            {
                nom: spark.read.format("delta").load(construire.chemin(nom))
                for nom in controles.TABLES
            },
            Path(os.environ.get("QUALITE_DIR", "/work/data/qualite")),
        )
        metriques.pousser(
            "silver_qualite",
            [
                ("smartgrid_silver_controle_succes", int(d["succes"]), {"suite": n})
                for n, d in bilan.items()
            ],
        )
        spark.stop()
    except Exception as erreur:  # noqa: BLE001 : toute panne technique donne le code 1
        print(f"erreur technique : {erreur!r}", file=sys.stderr)
        return 1
    ok = True
    for nom, detail in bilan.items():
        ok &= detail["succes"]
        echecs = detail.get("echecs", [])
        print(
            f"[{'OK' if detail['succes'] else 'ECHEC'}] {nom}"
            + (f" : {echecs}" if echecs else "")
        )
    return 0 if ok else 2


if __name__ == "__main__":
    sys.exit(main())
