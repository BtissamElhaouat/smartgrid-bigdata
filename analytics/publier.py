"""Phase 8 : publie la Gold et ml_results dans Postgres pour Power BI Desktop.

    docker compose exec spark python -m analytics.publier --chemin-delta s3a://lake/gold

1. Copie les tables Gold utiles et `ml_results` dans le schéma `gold` (JDBC, rechargement
   complet par TRUNCATE pour garder les vues valides).
2. Crée ou remplace les vues du schéma `publication`, les seules que lit Power BI
   (rôle `sg_lecture_publication`, voir governance/roles) :
   - aucune donnée au niveau client (`gold_profil_conso_client` n'est pas exportée) ;
   - consommation par poste et type de client **masquée sous le seuil k** (3 compteurs
     actifs par défaut) : un segment trop petit révélerait la consommation d'un client.

Connexion : variables POSTGRES_USER, POSTGRES_PASSWORD, POSTGRES_DB (service `spark`, C-01)
et SMARTGRID_POSTGRES_HOTE (défaut `postgres`).
Codes de retour : 0 succès, 1 erreur technique, 2 contrôle en échec (totaux différents).
"""

from __future__ import annotations

import argparse
import logging
import os
import sys

LOG = logging.getLogger("analytics.publier")

# Tables Delta copiées dans le schéma `gold` de Postgres (jamais le profil client).
TABLES = (
    "gold_dim_poste",
    "gold_dim_temps",
    "gold_fact_charge_poste_horaire",
    "gold_fact_surcharge",
    "gold_fact_conso_horaire",
    "ml_results",
)
TABLES_INTERDITES = frozenset({"gold_profil_conso_client"})


def vues_publication(seuil_k: int) -> dict[str, str]:
    """SQL Postgres des vues `publication.*`, dans l'ordre de création."""
    if seuil_k < 1:
        raise ValueError("le seuil k doit valoir au moins 1")
    return {
        "dim_poste": """
            SELECT poste_id, poste_nom, secteur, capacite_kva, capacite_kw,
                   latitude, longitude
            FROM gold.gold_dim_poste""",
        "dim_temps": """
            SELECT heure_ts, heure_locale, date, heure, tranche_horaire, jour_semaine,
                   est_weekend, est_ferie, mois, saison
            FROM gold.gold_dim_temps""",
        "charge_poste_horaire": """
            SELECT poste_id, heure_ts, date, energie_kwh, charge_max_kw, charge_moy_kw,
                   capacite_kw, taux_charge_max_pct, taux_charge_moy_pct,
                   est_surcharge, est_alerte, duree_surcharge_min
            FROM gold.gold_fact_charge_poste_horaire""",
        "surcharge": """
            SELECT surcharge_id, poste_id, debut_ts, fin_ts, date, tranche_horaire,
                   duree_min, taux_charge_pic_pct, energie_excedentaire_kwh
            FROM gold.gold_fact_surcharge""",
        "conso_type_client": f"""
            SELECT poste_id, type_client, heure_ts, date, nb_compteurs_actifs,
                   nb_compteurs_actifs < {seuil_k} AS est_masque,
                   CASE WHEN nb_compteurs_actifs >= {seuil_k} THEN energie_kwh END
                       AS energie_kwh,
                   CASE WHEN nb_compteurs_actifs >= {seuil_k} THEN puissance_max_kw END
                       AS puissance_max_kw,
                   taux_completude_pct
            FROM gold.gold_fact_conso_horaire""",
        "prevision": """
            SELECT poste_id, cible_ts, scoring_ts, horizon_h, charge_prevue_kw,
                   taux_charge_prevu_pct, est_surcharge_prevue, seuil_decision_pct,
                   charge_reelle_kw, taux_charge_reel_pct, model_version,
                   scoring_ts = max(scoring_ts) OVER () AS est_dernier_scoring
            FROM gold.ml_results""",
    }


def _jdbc() -> tuple[str, dict[str, str]]:
    hote = os.environ.get("SMARTGRID_POSTGRES_HOTE", "postgres")
    base = os.environ["POSTGRES_DB"]
    proprietes = {
        "user": os.environ["POSTGRES_USER"],
        "password": os.environ["POSTGRES_PASSWORD"],
        "driver": "org.postgresql.Driver",
    }
    return f"jdbc:postgresql://{hote}:5432/{base}", proprietes


def _executer_sql(
    spark, url: str, proprietes: dict[str, str], ordres: list[str]
) -> None:
    """Exécute des ordres SQL dans Postgres par le pilote JDBC de la JVM de Spark."""
    jvm = spark.sparkContext._jvm
    props = jvm.java.util.Properties()
    for cle in ("user", "password"):
        props.setProperty(cle, proprietes[cle])
    connexion = jvm.java.sql.DriverManager.getConnection(url, props)
    try:
        instruction = connexion.createStatement()
        for ordre in ordres:
            instruction.execute(ordre)
    finally:
        connexion.close()


def _compter(spark, url: str, proprietes: dict[str, str], requete: str) -> float:
    return (
        spark.read.jdbc(url, f"({requete}) AS t", properties=proprietes).first()[0]
        or 0.0
    )


def publier(spark, chemin_delta: str, seuil_k: int) -> bool:
    url, proprietes = _jdbc()
    _executer_sql(
        spark,
        url,
        proprietes,
        ["CREATE SCHEMA IF NOT EXISTS gold", "CREATE SCHEMA IF NOT EXISTS publication"],
    )
    for table in TABLES:
        assert table not in TABLES_INTERDITES
        df = spark.read.format("delta").load(f"{chemin_delta.rstrip('/')}/{table}")
        # TRUNCATE au lieu de DROP : les vues de `publication` restent valides.
        df.write.option("truncate", "true").jdbc(
            url, f"gold.{table}", mode="overwrite", properties=proprietes
        )
        LOG.info("gold.%s : %d lignes", table, df.count())
    _executer_sql(
        spark,
        url,
        proprietes,
        [
            f"CREATE OR REPLACE VIEW publication.{nom} AS {sql}"
            for nom, sql in vues_publication(seuil_k).items()
        ],
    )
    LOG.info("vues publication.* créées (seuil k = %d)", seuil_k)

    # Contrôle : l'énergie publiée par poste est celle de la Gold Delta.
    delta = (
        spark.read.format("delta")
        .load(f"{chemin_delta.rstrip('/')}/gold_fact_charge_poste_horaire")
        .agg({"energie_kwh": "sum"})
        .first()[0]
        or 0.0
    )
    publie = _compter(
        spark,
        url,
        proprietes,
        "SELECT sum(energie_kwh) FROM publication.charge_poste_horaire",
    )
    masques = _compter(
        spark,
        url,
        proprietes,
        "SELECT count(*) FROM publication.conso_type_client WHERE est_masque",
    )
    LOG.info("segments masqués (moins de %d compteurs) : %d", seuil_k, int(masques))
    ok = abs(float(delta) - float(publie)) < 0.01
    LOG.log(
        logging.INFO if ok else logging.ERROR,
        "[%s] énergie Gold %.3f kWh, publiée %.3f kWh",
        "OK" if ok else "ÉCHEC",
        delta,
        publie,
    )
    return ok


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO, format="%(levelname)s %(name)s : %(message)s"
    )
    p = argparse.ArgumentParser(description="Publie la Gold dans Postgres (Power BI).")
    p.add_argument(
        "--chemin-delta",
        default=os.environ.get("SMARTGRID_CHEMIN_GOLD", "s3a://lake/gold"),
    )
    p.add_argument("--seuil-k", type=int, default=3)
    args = p.parse_args(argv)
    try:
        from analytics.spark import obtenir_spark

        spark = obtenir_spark("publication", delta=True)
        return 0 if publier(spark, args.chemin_delta, args.seuil_k) else 2
    except Exception:  # tout échec technique donne le code 1
        LOG.exception("publication impossible")
        return 1


if __name__ == "__main__":
    sys.exit(main())
