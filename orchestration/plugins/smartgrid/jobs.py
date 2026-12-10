"""Catalogue des jobs appelés par Airflow (contrat C-05) et construction de leurs commandes.

Chaque job est une commande en ligne (`python -m ...`) qui respecte les codes de retour du
projet : 0 succès, 1 erreur technique, 2 contrôle qualité ou métier en échec.

Configuration (variables d'environnement du conteneur Airflow, déclarées par A dans C-01) :
- SMARTGRID_MODE : `mock` (défaut) ou `reel`. En mock, les jobs de A sont simulés tant que
  C-05 n'est pas figé, et la Gold est construite sur les données simulées d'`analytics/`.
- SMARTGRID_EXEC_PREFIX : préfixe des jobs Spark, par exemple
  `docker exec -w /work smartgrid-spark` (plan B). Vide : exécution dans le conteneur Airflow.
- SMARTGRID_CHEMIN_DELTA : racine des tables Delta (défaut `/work/data/delta`).
- SMARTGRID_CMD_<JOB> : commande d'un job de A, par exemple
  `SMARTGRID_CMD_BRONZE="python -m lakehouse.bronze.job"`. A remplit ainsi C-05 sans
  modifier le code de B ; les arguments de fenêtre sont ajoutés automatiquement.
"""

from __future__ import annotations

import os
import shlex
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

FORMAT_TS = "%Y-%m-%d %H:%M:%S"


@dataclass(frozen=True)
class Job:
    nom: str
    proprietaire: str  # "A" ou "B"
    description: str
    module: str | None = None  # None : commande à fournir par A (C-05)
    arguments: tuple[str, ...] = ()
    fenetre: bool = True  # ajoute --date-debut et --date-fin


JOBS: dict[str, Job] = {
    j.nom: j
    for j in (
        Job("ingestion_verifier", "A", "Vérifie que le flux Kafka arrive (C-05)"),
        Job("bronze", "A", "Charge les nouveaux messages dans bronze_* (C-05)"),
        Job(
            "qualite_silver", "A", "Contrôles Great Expectations et quarantaine (C-05)"
        ),
        Job("silver", "A", "Nettoie et pseudonymise vers silver_* (C-05)"),
        Job(
            "gold",
            "B",
            "Construit la Gold et le cube sur la fenêtre, avec contrôles",
            "analytics.build",
            ("--sortie", "delta", "--chemin-delta", "{chemin_delta}"),
        ),
        Job(
            "scoring",
            "B",
            "Prévoit les 24 h à venir pour chaque poste et écrit ml_results",
            "ml.pipeline",
            (
                "--source",
                "gold",
                "--chemin-delta",
                "{chemin_delta}",
                "--etape",
                "scoring",
                "--sortie",
                "delta",
                "--scoring-ts",
                "{fin}",
            ),
            fenetre=False,
        ),
        Job(
            "entrainement",
            "B",
            "Réentraîne le modèle, le journalise dans MLflow et le promeut s'il bat la référence",
            "ml.pipeline",
            (
                "--source",
                "gold",
                "--chemin-delta",
                "{chemin_delta}",
                "--etape",
                "entrainement",
            ),
            fenetre=False,
        ),
        Job(
            "collecte_metriques",
            "B",
            "Calcule la fraîcheur et les métriques du modèle, les pousse au Pushgateway (C-06)",
            "orchestration.plugins.smartgrid.collecteur",
            ("--chemin-delta", "{chemin_delta}"),
            fenetre=False,
        ),
    )
}


@dataclass(frozen=True)
class Fenetre:
    debut: datetime
    fin: datetime

    @property
    def debut_str(self) -> str:
        return self.debut.strftime(FORMAT_TS)

    @property
    def fin_str(self) -> str:
        return self.fin.strftime(FORMAT_TS)


def fenetre_traitement(fin: datetime | None, heures: int) -> Fenetre:
    """Fenêtre [fin − heures, fin[ alignée sur l'heure, en UTC.

    Retraiter plusieurs heures à chaque exécution absorbe les relevés arrivés en retard ;
    c'est sans risque car les écritures Delta remplacent la fenêtre (idempotence).
    """
    if heures < 1:
        raise ValueError("la fenêtre doit couvrir au moins une heure")
    fin = (
        (fin or datetime.now(UTC))
        .astimezone(UTC)
        .replace(minute=0, second=0, microsecond=0)
    )
    return Fenetre(fin - timedelta(hours=heures), fin)


def mode(env: Mapping[str, str] | None = None) -> str:
    valeur = (env if env is not None else os.environ).get("SMARTGRID_MODE", "mock")
    if valeur not in ("mock", "reel"):
        raise ValueError(f"SMARTGRID_MODE doit valoir mock ou reel, pas {valeur!r}")
    return valeur


def construire_commande(
    nom: str, fenetre: Fenetre, env: Mapping[str, str] | None = None
) -> list[str] | None:
    """Commande (argv) du job, ou None si le job est simulé (job de A en mode mock)."""
    env = env if env is not None else os.environ
    job = JOBS[nom]
    surcharge = env.get(f"SMARTGRID_CMD_{nom.upper()}", "").strip()
    if surcharge:
        base = shlex.split(surcharge)
    elif job.module:
        base = ["python", "-m", job.module]
    elif mode(env) == "mock":
        return None
    else:
        raise RuntimeError(
            f"job {nom} : aucune commande. A doit la fournir dans C-05 "
            f"(variable SMARTGRID_CMD_{nom.upper()})"
        )

    valeurs = {
        "chemin_delta": env.get("SMARTGRID_CHEMIN_DELTA", "/work/data/delta"),
        "debut": fenetre.debut_str,
        "fin": fenetre.fin_str,
    }
    argv = base + [a.format(**valeurs) for a in job.arguments]
    if job.fenetre:
        argv += ["--date-debut", fenetre.debut_str, "--date-fin", fenetre.fin_str]
    if nom == "gold":
        # Mock : Gold construite sur les données simulées d'analytics/ (26 jours dès le 23/11).
        argv += (
            ["--source", "mock", "--mock-jours", "26"]
            if mode(env) == "mock"
            else ["--source", "silver"]
        )
    if surcharge:
        return argv  # commande complète fournie par A : pas de préfixe
    return shlex.split(env.get("SMARTGRID_EXEC_PREFIX", "")) + argv
