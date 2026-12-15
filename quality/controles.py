"""Contrôles de qualité des tables Silver avec Great Expectations (GX 1.x).

Une suite par table. Le résultat est écrit en Data Docs (pages HTML, voir `rapport_html`).
Les règles de nettoyage (quarantaine) sont dans `lakehouse/silver/releves.py` ; ici on vérifie
que ce qui reste en Silver respecte le contrat C-04.
"""

from __future__ import annotations

from pathlib import Path

import great_expectations as gx
import great_expectations.expectations as gxe
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

TABLES = [
    "silver_releve",
    "silver_poste",
    "silver_client",
    "silver_compteur",
    "silver_intervention",
]
TYPES_CLIENT = ["residentiel", "commercial", "industriel"]
HEX64 = r"^[0-9a-f]{64}$"
PART_IMPUTES_MAX = 0.05


def _non_nuls(*colonnes: str):
    return [gxe.ExpectColumnValuesToNotBeNull(column=c) for c in colonnes]


def _preparer(nom: str, df: DataFrame) -> DataFrame:
    """Colonnes dérivées pour exprimer des règles qui ne sont pas des colonnes de la table."""
    if nom == "silver_releve":
        return df.withColumn(
            "_decalage_pas_min",
            F.minute("mesure_ts") % 15 + F.second("mesure_ts"),
        ).withColumn("_impute_0_1", F.col("est_impute").cast("int"))
    return df


def suites(tables: dict[str, DataFrame]) -> dict[str, list]:
    """Expectations de chaque table. Les clés étrangères utilisent les autres tables Silver."""
    postes = [r[0] for r in tables["silver_poste"].select("poste_id").collect()]
    clients = [
        r[0] for r in tables["silver_client"].select("client_pseudo_id").collect()
    ]
    compteurs = [
        r[0] for r in tables["silver_compteur"].select("compteur_id").collect()
    ]
    return {
        "silver_releve": [
            gxe.ExpectTableRowCountToBeBetween(min_value=1),
            *_non_nuls(
                "compteur_id",
                "mesure_ts",
                "index_kwh",
                "puissance_kw",
                "tension_v",
                "est_impute",
            ),
            gxe.ExpectCompoundColumnsToBeUnique(
                column_list=["compteur_id", "mesure_ts"]
            ),
            gxe.ExpectColumnValuesToMatchRegex(
                column="compteur_id", regex=r"^CPT-[0-9]{6}$"
            ),
            gxe.ExpectColumnValuesToBeBetween(column="index_kwh", min_value=0),
            gxe.ExpectColumnValuesToBeBetween(
                column="puissance_kw", min_value=0, max_value=500
            ),
            gxe.ExpectColumnValuesToBeBetween(
                column="tension_v", min_value=190, max_value=250
            ),
            gxe.ExpectColumnValuesToBeInSet(column="_decalage_pas_min", value_set=[0]),
            gxe.ExpectColumnMeanToBeBetween(
                column="_impute_0_1", min_value=0, max_value=PART_IMPUTES_MAX
            ),
            gxe.ExpectColumnValuesToBeInSet(
                column="compteur_id", value_set=compteurs, mostly=0.999
            ),
        ],
        "silver_poste": [
            gxe.ExpectTableRowCountToBeBetween(min_value=1),
            *_non_nuls("poste_id", "secteur", "capacite_kva"),
            gxe.ExpectColumnValuesToBeUnique(column="poste_id"),
            gxe.ExpectColumnValuesToBeBetween(
                column="capacite_kva", min_value=1, max_value=10000
            ),
            gxe.ExpectColumnValuesToBeBetween(
                column="latitude", min_value=33, max_value=34
            ),
            gxe.ExpectColumnValuesToBeBetween(
                column="longitude", min_value=-8.5, max_value=-7
            ),
        ],
        "silver_client": [
            gxe.ExpectTableRowCountToBeBetween(min_value=1),
            # Aucune colonne identifiante : le schéma est exactement celui de C-04.
            gxe.ExpectTableColumnsToMatchSet(
                column_set=["client_pseudo_id", "type_client"], exact_match=True
            ),
            *_non_nuls("client_pseudo_id", "type_client"),
            gxe.ExpectColumnValuesToBeUnique(column="client_pseudo_id"),
            gxe.ExpectColumnValuesToMatchRegex(column="client_pseudo_id", regex=HEX64),
            gxe.ExpectColumnValuesToBeInSet(
                column="type_client", value_set=TYPES_CLIENT
            ),
        ],
        "silver_compteur": [
            gxe.ExpectTableRowCountToBeBetween(min_value=1),
            *_non_nuls(
                "compteur_id", "poste_id", "client_pseudo_id", "date_mise_service"
            ),
            gxe.ExpectColumnValuesToBeUnique(column="compteur_id"),
            gxe.ExpectColumnValuesToBeInSet(column="poste_id", value_set=postes),
            gxe.ExpectColumnValuesToBeInSet(
                column="client_pseudo_id", value_set=clients
            ),
        ],
        "silver_intervention": [
            *_non_nuls("intervention_id", "compteur_id", "type_intervention", "statut"),
            gxe.ExpectColumnValuesToBeUnique(column="intervention_id"),
            gxe.ExpectColumnValuesToBeInSet(
                column="statut", value_set=["ouverte", "cloturee"]
            ),
            gxe.ExpectColumnValuesToBeInSet(column="compteur_id", value_set=compteurs),
        ],
    }


IDENTIFIANTS_INTERDITS = {
    "client_id",
    "prenom",
    "nom",
    "cin",
    "adresse",
    "telephone",
    "email",
}
MOTIF_IDENTIFIANT = r"CLI-[0-9]{6}|@example\.com|^ZZ[0-9]+"


def identifiants_directs(tables: dict[str, DataFrame]) -> dict:
    """Aucun nom de colonne ni valeur d'identifiant direct (client_id, e-mail, CIN) en Silver."""
    trouves = []
    for nom, df in tables.items():
        trouves += [f"{nom}.{c}" for c in df.columns if c in IDENTIFIANTS_INTERDITS]
        for colonne, type_ in df.dtypes:
            if (
                type_ == "string"
                and df.filter(F.col(colonne).rlike(MOTIF_IDENTIFIANT)).limit(1).count()
            ):
                trouves.append(f"{nom}.{colonne} (valeur)")
    return {"succes": not trouves, "echecs": trouves}


def controler(tables: dict[str, DataFrame], dossier: Path) -> dict[str, dict]:
    """Valide chaque table, écrit les Data Docs dans `dossier`, rend un bilan par table."""
    dossier.mkdir(parents=True, exist_ok=True)
    contexte = gx.get_context(mode="file", project_root_dir=str(dossier))
    source = contexte.data_sources.add_or_update_spark(name="spark")
    attendues = suites(tables)
    bilan: dict[str, dict] = {}
    for nom in TABLES:
        try:
            actif = source.get_asset(nom)
        except LookupError:
            actif = source.add_dataframe_asset(name=nom)
        definition = next(iter(actif.batch_definitions), None) or (
            actif.add_batch_definition_whole_dataframe("tout")
        )
        suite = contexte.suites.add_or_update(
            gx.ExpectationSuite(name=nom, expectations=attendues[nom])
        )
        validation = contexte.validation_definitions.add_or_update(
            gx.ValidationDefinition(name=nom, data=definition, suite=suite)
        )
        resultat = validation.run(
            batch_parameters={"dataframe": _preparer(nom, tables[nom])},
            result_format="SUMMARY",
        )
        echecs = [
            f"{r.expectation_config.type}({r.expectation_config.kwargs.get('column') or r.expectation_config.kwargs.get('column_list', '')})"
            for r in resultat.results
            if not r.success
        ]
        bilan[nom] = {"succes": bool(resultat.success), "echecs": echecs}
    contexte.build_data_docs()
    bilan["aucun_identifiant_direct"] = identifiants_directs(tables)
    return bilan


def rapport_html(dossier: Path) -> Path:
    return dossier / "gx" / "uncommitted" / "data_docs" / "local_site" / "index.html"
