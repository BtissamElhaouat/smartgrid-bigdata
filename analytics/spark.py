"""Obtention d'une session Spark, locale ou Fabric."""

from __future__ import annotations

import os
import sys
import tempfile
from pathlib import Path

from pyspark.sql import SparkSession


def _hadoop_home_factice() -> None:
    """Sous Windows, Hadoop exige HADOOP_HOME pour démarrer.

    Un dossier vide suffit pour calculer en mémoire. L'écriture de fichiers demande en
    plus winutils.exe : on écrit donc sur Fabric, ou sous Linux ou Docker.
    """
    if os.name == "nt" and not os.environ.get("HADOOP_HOME"):
        dossier = Path(tempfile.gettempdir()) / "hadoop_factice"
        (dossier / "bin").mkdir(parents=True, exist_ok=True)
        os.environ["HADOOP_HOME"] = str(dossier)


def jars_delta_presents() -> bool:
    """Vrai si le jar Delta est déjà dans le classpath de pyspark (image Spark de A).

    Dans ce cas, on ne télécharge pas Delta depuis Maven au démarrage : c'est plus rapide,
    cela marche hors ligne et évite deux versions du même jar.
    """
    import pyspark

    dossier = Path(pyspark.__file__).parent / "jars"
    return any(dossier.glob("delta-spark_*.jar"))


def obtenir_spark(app: str = "analytics", delta: bool = False) -> SparkSession:
    """Renvoie la session active (Fabric) ou en crée une petite en local.

    Args:
        app: nom de l'application Spark.
        delta: active l'extension Delta (nécessaire pour écrire en local).
    """
    active = SparkSession.getActiveSession()
    if active is not None:
        return active

    _hadoop_home_factice()
    # Les workers Python doivent utiliser le même interpréteur que le driver (venv), sinon
    # Spark lance le « python » du PATH, qui peut être une autre version.
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    builder = (
        SparkSession.builder.master(os.environ.get("SPARK_MASTER", "local[2]"))
        .appName(app)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "2g"))
        .config(
            "spark.sql.shuffle.partitions",
            os.environ.get("SPARK_SHUFFLE_PARTITIONS", "4"),
        )
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
    )
    if delta:
        builder = builder.config(
            "spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension"
        ).config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        if not jars_delta_presents():
            from delta import configure_spark_with_delta_pip

            builder = configure_spark_with_delta_pip(builder)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark
