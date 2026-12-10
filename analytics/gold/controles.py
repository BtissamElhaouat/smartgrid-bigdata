"""Contrôles de cohérence de la Gold. Un échec donne le code de retour 2."""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import SparkSession

TOLERANCE_RELATIVE = (
    1e-6  # écart toléré : arrondis à 4 décimales cumulés sur des milliers de lignes
)


def _egal(a: float, b: float) -> bool:
    return abs(a - b) <= TOLERANCE_RELATIVE * max(abs(a), abs(b)) + 0.01


@dataclass(frozen=True)
class ResultatControle:
    nom: str
    ok: bool
    detail: str


def _scalaire(spark: SparkSession, requete: str) -> float:
    valeur = spark.sql(requete).first()[0]
    return float(valeur or 0.0)


def controler(
    spark: SparkSession, date_debut: str, date_fin: str, pas_h: float
) -> list[ResultatControle]:
    """Vérifie la conservation de l'énergie et la cohérence des dimensions."""
    resultats = []

    silver = _scalaire(
        spark,
        f"SELECT SUM(puissance_kw) * {pas_h} FROM silver_releve "
        f"WHERE mesure_ts >= TIMESTAMP '{date_debut}' AND mesure_ts < TIMESTAMP '{date_fin}'",
    )
    enrichi = _scalaire(spark, "SELECT SUM(energie_kwh) FROM gold_tmp_releve_enrichi")
    resultats.append(
        ResultatControle(
            "releves_rattaches",
            _egal(silver, enrichi),
            f"énergie Silver {silver:.3f} kWh, rattachée à un compteur et un client {enrichi:.3f} kWh "
            "(un écart signale des relevés orphelins ou hors période de service)",
        )
    )

    conso = _scalaire(spark, "SELECT SUM(energie_kwh) FROM gold_fact_conso_horaire")
    charge = _scalaire(
        spark, "SELECT SUM(energie_kwh) FROM gold_fact_charge_poste_horaire"
    )
    resultats.append(
        ResultatControle(
            "conservation_energie_faits",
            _egal(conso, enrichi) and _egal(charge, enrichi),
            f"relevés {enrichi:.3f}, conso horaire {conso:.3f}, charge poste {charge:.3f} kWh",
        )
    )

    sans_capacite = _scalaire(
        spark,
        "SELECT COUNT(*) FROM gold_dim_poste WHERE capacite_kw IS NULL OR capacite_kw <= 0",
    )
    resultats.append(
        ResultatControle(
            "capacite_postes",
            sans_capacite == 0,
            f"{int(sans_capacite)} poste(s) sans capacité valide",
        )
    )

    postes_inconnus = _scalaire(
        spark,
        "SELECT COUNT(DISTINCT e.poste_id) FROM gold_tmp_releve_enrichi e "
        "LEFT ANTI JOIN gold_dim_poste p ON e.poste_id = p.poste_id",
    )
    resultats.append(
        ResultatControle(
            "postes_references",
            postes_inconnus == 0,
            f"{int(postes_inconnus)} poste(s) absents de gold_dim_poste",
        )
    )
    return resultats


def controler_cube(spark: SparkSession) -> list[ResultatControle]:
    """Le total général du cube doit être égal au total des faits."""
    total_cube = _scalaire(
        spark,
        "SELECT SUM(energie_kwh) FROM gold_cube_charge WHERE niveau_agregation = 'total'",
    )
    total_faits = _scalaire(
        spark, "SELECT SUM(energie_kwh) FROM gold_fact_conso_horaire"
    )
    return [
        ResultatControle(
            "cube_total",
            _egal(total_cube, total_faits),
            f"cube {total_cube:.3f} kWh, faits {total_faits:.3f} kWh",
        )
    ]
