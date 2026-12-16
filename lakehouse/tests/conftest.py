"""Session Spark locale avec Delta, pour les tests Bronze (à lancer dans le conteneur Spark)."""

from __future__ import annotations

import shutil

import pytest


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    pytest.importorskip("delta")
    if not (shutil.which("java")):
        pytest.skip("Java introuvable : lancer ces tests dans le conteneur Spark")
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[2]")
        .appName("tests-bronze")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.memory", "1g")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture(autouse=True)
def silver_isole(tmp_path, monkeypatch):
    """Aucun test ne lit la liste d'effacement réelle (`s3a://lake/silver`) de la pile."""
    monkeypatch.setenv("SILVER_ROOT", (tmp_path / "silver-isole").as_posix())
