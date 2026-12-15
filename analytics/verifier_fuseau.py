"""Vérifie que la JVM de Spark connaît l'heure légale actuelle du Maroc.

Le Maroc est passé en UTC+0 permanent le 20/09/2026 (décret n° 2.26.530, tzdata 2026c).
Une JVM plus ancienne garde UTC+1 : toutes les heures locales et les tranches horaires de
la Gold seraient alors décalées d'une heure.

Usage (dans le venv local ou dans le conteneur Spark) :
    python -m analytics.verifier_fuseau

Codes de retour : 0 tzdata à jour, 2 tzdata trop ancienne, 1 erreur technique.
"""

from __future__ import annotations

import os
import sys
import tempfile
from pathlib import Path

CAS = (
    # (instant UTC, heure locale attendue, explication)
    ("2026-07-01 12:00:00", "2026-07-01 13:00:00", "avant le 20/09/2026 : UTC+1"),
    ("2026-11-23 12:00:00", "2026-11-23 12:00:00", "après le 20/09/2026 : UTC+0"),
)


def main() -> int:
    if os.name == "nt" and not os.environ.get("HADOOP_HOME"):
        # Hadoop exige HADOOP_HOME sous Windows ; un dossier vide suffit pour calculer.
        dossier = Path(tempfile.gettempdir()) / "hadoop_factice"
        (dossier / "bin").mkdir(parents=True, exist_ok=True)
        os.environ["HADOOP_HOME"] = str(dossier)
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

    try:
        from pyspark.sql import SparkSession

        spark = (
            SparkSession.builder.master("local[1]")
            .appName("verifier-fuseau")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.ui.enabled", "false")
            .config("spark.ui.showConsoleProgress", "false")
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("ERROR")
        jvm = spark.sparkContext._jvm
        print("Java   :", jvm.java.lang.System.getProperty("java.version"))
        print("tzdata :", jvm.sun.util.calendar.ZoneInfoFile.getVersion())

        ok = True
        for utc, attendu, explication in CAS:
            # CAST en STRING : l'heure est formatée par Spark, pas convertie par Python.
            obtenu = spark.sql(
                f"SELECT CAST(from_utc_timestamp(TIMESTAMP '{utc}', 'Africa/Casablanca') AS STRING)"
            ).first()[0]
            bon = obtenu == attendu
            ok = ok and bon
            print(
                f"{utc} UTC -> {obtenu} locale  [{'OK' if bon else 'FAUX'}] attendu {attendu} ({explication})"
            )
        spark.stop()
    except Exception as exc:  # noqa: BLE001 : toute erreur technique (Java absent…) donne le code 1
        print("Erreur technique :", exc, file=sys.stderr)
        return 1

    if ok:
        print(
            "=> tzdata à jour : la Gold calcule correctement l'heure locale marocaine."
        )
        return 0
    print("=> tzdata trop ancienne (< 2026c) : mettre à jour Java ou l'image Spark.")
    return 2


if __name__ == "__main__":
    sys.exit(main())
