"""Contrôle de bout en bout de la pile, à lancer dans le conteneur Spark.

    docker compose --profile base --profile lac --profile ml exec spark python -m infra.verifier_stack

Lit le topic `releve`, écrit puis relit une table Delta sur MinIO, vérifie le fuseau marocain
et enregistre un artefact dans MLflow. Codes de retour : 0 tout va bien, 2 contrôle en échec,
1 erreur technique.
"""

from __future__ import annotations

import os
import sys

DELTA_PATH = "s3a://lake/essai/releve"


def main() -> int:
    try:
        import mlflow
        from pyspark.sql import SparkSession

        spark = SparkSession.builder.appName("verifier-stack").getOrCreate()
        spark.sparkContext.setLogLevel("ERROR")

        raw = (
            spark.read.format("kafka")
            .option("kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP_SERVERS"])
            .option("subscribe", "releve")
            .load()
        )
        messages = raw.selectExpr(
            "CAST(key AS STRING) AS compteur_id", "CAST(value AS STRING) AS json"
        )
        written = messages.count()
        messages.write.format("delta").mode("overwrite").save(DELTA_PATH)
        read_back = spark.read.format("delta").load(DELTA_PATH).count()

        local = spark.sql(
            "SELECT CAST(from_utc_timestamp(TIMESTAMP '2026-12-01 12:00:00', 'Africa/Casablanca') AS STRING)"
        ).first()[0]

        mlflow.set_experiment("verification")
        with mlflow.start_run():
            mlflow.log_metric("messages", written)
            mlflow.log_text("ok", "essai.txt")

        checks = {
            "messages dans Kafka": written > 0,
            "Delta relu à l'identique": read_back == written,
            "fuseau UTC+0 en décembre 2026": local == "2026-12-01 12:00:00",
        }
        spark.stop()
    except Exception as error:  # noqa: BLE001 : toute panne technique donne le code 1
        print(f"erreur technique : {error}", file=sys.stderr)
        return 1

    print(
        f"{written} messages lus, {read_back} relus depuis Delta, heure locale {local}"
    )
    for label, ok in checks.items():
        print(f"[{'OK' if ok else 'ECHEC'}] {label}")
    return 0 if all(checks.values()) else 2


if __name__ == "__main__":
    sys.exit(main())
