"""Suivi MLflow : configuration, journalisation et registre du modèle."""

from __future__ import annotations

import logging
import os
from pathlib import Path

import mlflow
from mlflow import MlflowClient

from ml.config import ParametresML

LOG = logging.getLogger("ml.suivi")
# Suivi local (sans serveur MLflow) : sous mlruns/, ignoré par git. Le conteneur Linux
# utilise un sous-dossier distinct (les chemins d'artefacts Windows et Linux diffèrent).
DOSSIER_LOCAL = Path(
    os.environ.get(
        "ML_DOSSIER_MLRUNS", Path(__file__).resolve().parent.parent / "mlruns"
    )
)
PIP_MODELE = ["pyspark==3.5.3"]  # évite l'inférence (lente) des dépendances par MLflow


def configurer_mlflow(experience: str) -> str:
    """Utilise MLFLOW_TRACKING_URI (serveur du Compose en plan B), sinon une base SQLite locale."""
    os.environ.setdefault("MLFLOW_DISABLE_AGENT_HINT", "1")
    uri = os.environ.get("MLFLOW_TRACKING_URI")
    local = not uri
    if local:
        DOSSIER_LOCAL.mkdir(parents=True, exist_ok=True)
        uri = f"sqlite:///{(DOSSIER_LOCAL / 'mlflow.db').as_posix()}"
    mlflow.set_tracking_uri(uri)
    if mlflow.get_experiment_by_name(experience) is None:
        artefacts = (DOSSIER_LOCAL / "artefacts").as_uri() if local else None
        mlflow.create_experiment(experience, artifact_location=artefacts)
    mlflow.set_experiment(experience)
    return uri


def journaliser_modele(modele, params: ParametresML) -> str | None:
    """Enregistre le modèle Spark dans le run actif et le registre. Renvoie la version.

    Sous Windows sans winutils.exe, Spark ne peut pas écrire le modèle : on le signale
    (étiquette `modele_enregistre = non`) sans faire échouer l'entraînement.
    """
    try:
        info = mlflow.spark.log_model(
            modele,
            artifact_path="modele",  # le module spark de MLflow 3.18 attend encore artifact_path
            registered_model_name=params.nom_modele,
            pip_requirements=PIP_MODELE,
        )
    except Exception as exc:  # noqa: BLE001 : l'échec d'écriture ne doit pas perdre le run
        LOG.warning(
            "modèle non enregistré (écriture Spark impossible ici ?) : %s",
            str(exc).splitlines()[0],
        )
        mlflow.set_tag("modele_enregistre", "non")
        return None
    mlflow.set_tag("modele_enregistre", "oui")
    return str(info.registered_model_version)


def promouvoir(params: ParametresML, version: str, etiquettes: dict[str, str]) -> None:
    """Pose l'alias de production sur la version et y attache le seuil de décision."""
    client = MlflowClient()
    for cle, valeur in etiquettes.items():
        client.set_model_version_tag(params.nom_modele, version, cle, valeur)
    client.set_registered_model_alias(
        params.nom_modele, params.alias_production, version
    )
    LOG.info(
        "version %s du modèle %s promue « %s »",
        version,
        params.nom_modele,
        params.alias_production,
    )


def charger_production(params: ParametresML):
    """Charge le modèle portant l'alias de production. Renvoie (modèle, seuil, version, run_id)."""
    client = MlflowClient()
    version = client.get_model_version_by_alias(
        params.nom_modele, params.alias_production
    )
    modele = mlflow.spark.load_model(
        f"models:/{params.nom_modele}@{params.alias_production}"
    )
    seuil = float(version.tags.get("seuil_decision_pct", params.seuil_surcharge_pct))
    return modele, seuil, str(version.version), version.run_id
