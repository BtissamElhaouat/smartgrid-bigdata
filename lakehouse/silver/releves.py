"""Nettoyage des relevés : de `bronze_kafka_releve` à `silver_releve` et à sa quarantaine.

Chaque ligne Bronze subit les règles ci-dessous, dans cet ordre ; la première qui échoue donne le
`motif` de la quarantaine. Rien n'est supprimé en silence : une ligne qui sort de Silver est
toujours dans `silver_quarantaine_releve`, avec son motif.

| Ordre | Motif | Règle |
|---|---|---|
| 1 | `compteur_invalide` | `compteur_id` absent ou différent de `CPT-` + 6 chiffres |
| 1 | `champ_manquant` | un champ du relevé est nul (message illisible compris) |
| 1 | `horodatage_non_aligne` | `mesure_ts` hors de :00, :15, :30, :45 |
| 1 | `emission_incoherente` | `emission_ts` antérieure à `mesure_ts` |
| 1 | `puissance_hors_plage` | `puissance_kw` < 0 ou > 500 |
| 1 | `tension_hors_plage` | `tension_v` hors de 190 à 250 V |
| 1 | `index_negatif` | `index_kwh` < 0 |
| 2 | `doublon` | même (`compteur_id`, `mesure_ts`) : la première émission est gardée |
| 3 | `index_decroissant` | index inférieur au plus grand index déjà vu pour ce compteur |
| 4 | `pic_puissance` | puissance éloignée de l'énergie du pas déduite des index (voir `TOLERANCE_*`) |

Les pas manquants (au plus `PAS_IMPUTABLES_MAX` d'affilée) sont ensuite comblés par interpolation
linéaire de l'index et de la puissance, la tension reprenant la dernière valeur : ces lignes portent
`est_impute = true`. Un trou plus long reste un trou.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

PAS_MINUTES = 15
PAS_HEURES = PAS_MINUTES / 60
PUISSANCE_MAX_KW = 500.0
TENSION_MIN_V, TENSION_MAX_V = 190.0, 250.0
PAS_IMPUTABLES_MAX = 4
# Une puissance est un pic si elle s'écarte de l'énergie des index de plus de max(plancher, part x énergie).
TOLERANCE_PLANCHER_KW = 0.05
TOLERANCE_RELATIVE = 0.5

CHAMPS = [
    "compteur_id",
    "mesure_ts",
    "emission_ts",
    "index_kwh",
    "puissance_kw",
    "tension_v",
]
COLONNES_SILVER = [
    "compteur_id",
    "mesure_ts",
    "index_kwh",
    "puissance_kw",
    "tension_v",
    "est_impute",
]


def _motif_de_forme(b: DataFrame) -> DataFrame:
    """Règles qui ne regardent qu'une ligne (ordre 1)."""
    absent = F.lit(False)
    for champ in CHAMPS:
        absent = absent | F.col(champ).isNull()
    motif = (
        F.when(
            F.col("compteur_id").isNotNull()
            & ~F.col("compteur_id").rlike(r"^CPT-[0-9]{6}$"),
            "compteur_invalide",
        )
        .when(F.col("compteur_id").isNull() | absent, "champ_manquant")
        .when(
            (F.minute("mesure_ts") % PAS_MINUTES != 0) | (F.second("mesure_ts") != 0),
            "horodatage_non_aligne",
        )
        .when(F.col("emission_ts") < F.col("mesure_ts"), "emission_incoherente")
        .when(
            (F.col("puissance_kw") < 0) | (F.col("puissance_kw") > PUISSANCE_MAX_KW),
            "puissance_hors_plage",
        )
        .when(
            (F.col("tension_v") < TENSION_MIN_V) | (F.col("tension_v") > TENSION_MAX_V),
            "tension_hors_plage",
        )
        .when(F.col("index_kwh") < 0, "index_negatif")
    )
    return b.withColumn("motif", motif)


def classer(bronze: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Sépare les relevés valides (colonnes de `CHAMPS`) des rejets (colonnes Bronze + `motif`)."""
    b = _motif_de_forme(bronze)
    ok = b.filter(F.col("motif").isNull())

    ordre_emission = Window.partitionBy("compteur_id", "mesure_ts").orderBy(
        "emission_ts", "_kafka_partition", "_kafka_offset"
    )
    ok = ok.withColumn("_rang", F.row_number().over(ordre_emission))
    doublons = ok.filter(F.col("_rang") > 1).withColumn("motif", F.lit("doublon"))
    ok = ok.filter(F.col("_rang") == 1)

    par_compteur = Window.partitionBy("compteur_id").orderBy("mesure_ts")
    plus_grand_avant = F.max("index_kwh").over(
        par_compteur.rowsBetween(Window.unboundedPreceding, -1)
    )
    ok = ok.withColumn("_max_avant", plus_grand_avant)
    decroissants = ok.filter(F.col("index_kwh") < F.col("_max_avant")).withColumn(
        "motif", F.lit("index_decroissant")
    )
    ok = ok.filter(
        F.col("_max_avant").isNull() | (F.col("index_kwh") >= F.col("_max_avant"))
    )

    # Puissance contre énergie : comparable seulement avec le pas précédent, présent et valide.
    avant = F.lag("index_kwh").over(par_compteur)
    ecart_min = (
        F.col("mesure_ts").cast("long")
        - F.lag("mesure_ts").over(par_compteur).cast("long")
    ) / 60
    energie_kw = (F.col("index_kwh") - avant) / PAS_HEURES
    ok = ok.withColumn("_energie_kw", F.when(ecart_min == PAS_MINUTES, energie_kw))
    seuil = F.greatest(
        F.lit(TOLERANCE_PLANCHER_KW), F.abs(F.col("_energie_kw")) * TOLERANCE_RELATIVE
    )
    pics_cond = F.col("_energie_kw").isNotNull() & (
        F.abs(F.col("puissance_kw") - F.col("_energie_kw")) > seuil
    )
    pics = ok.filter(pics_cond).withColumn("motif", F.lit("pic_puissance"))
    valides = ok.filter(~pics_cond).select(*CHAMPS)

    colonnes_rejet = [c for c in bronze.columns] + ["motif"]
    rejets = b.filter(F.col("motif").isNotNull()).select(*colonnes_rejet)
    for suite in (doublons, decroissants, pics):
        rejets = rejets.unionByName(suite.select(*colonnes_rejet))
    return valides, rejets


def imputer(valides: DataFrame) -> DataFrame:
    """Ajoute `est_impute` et comble les trous courts. Rend les colonnes de `COLONNES_SILVER`."""
    pas = F.expr(f"INTERVAL {PAS_MINUTES} MINUTES")
    bornes = valides.groupBy("compteur_id").agg(
        F.min("mesure_ts").alias("debut"), F.max("mesure_ts").alias("fin")
    )
    grille = bornes.select(
        "compteur_id", F.explode(F.sequence("debut", "fin", pas)).alias("mesure_ts")
    )
    observes = valides.select(
        *CHAMPS[:1], "mesure_ts", "index_kwh", "puissance_kw", "tension_v"
    )
    j = grille.join(observes, ["compteur_id", "mesure_ts"], "left").withColumn(
        "_vu", F.col("index_kwh").isNotNull()
    )

    ordre = Window.partitionBy("compteur_id").orderBy("mesure_ts")
    passe = ordre.rowsBetween(Window.unboundedPreceding, Window.currentRow)
    futur = ordre.rowsBetween(Window.currentRow, Window.unboundedFollowing)

    def dernier(col: str):
        return F.last(F.when(F.col("_vu"), F.col(col)), ignorenulls=True).over(passe)

    def prochain(col: str):
        return F.first(F.when(F.col("_vu"), F.col(col)), ignorenulls=True).over(futur)

    j = (
        j.withColumn("_t0", dernier("mesure_ts"))
        .withColumn("_t1", prochain("mesure_ts"))
        .withColumn("_i0", dernier("index_kwh"))
        .withColumn("_i1", prochain("index_kwh"))
        .withColumn("_p0", dernier("puissance_kw"))
        .withColumn("_p1", prochain("puissance_kw"))
        .withColumn("_v0", dernier("tension_v"))
    )
    secondes = lambda c: F.col(c).cast("long")
    pas_trou = (secondes("_t1") - secondes("_t0")) / (PAS_MINUTES * 60) - 1
    comblable = (
        (~F.col("_vu"))
        & F.col("_t0").isNotNull()
        & F.col("_t1").isNotNull()
        & (pas_trou <= PAS_IMPUTABLES_MAX)
    )
    part = (secondes("mesure_ts") - secondes("_t0")) / (
        secondes("_t1") - secondes("_t0")
    )

    def interpole(debut: str, fin: str):
        return F.col(debut) + part * (F.col(fin) - F.col(debut))

    imputes = j.filter(comblable).select(
        "compteur_id",
        "mesure_ts",
        interpole("_i0", "_i1").alias("index_kwh"),
        interpole("_p0", "_p1").alias("puissance_kw"),
        F.col("_v0").alias("tension_v"),
        F.lit(True).alias("est_impute"),
    )
    reels = valides.select(*COLONNES_SILVER[:-1]).withColumn("est_impute", F.lit(False))
    return reels.unionByName(imputes)
