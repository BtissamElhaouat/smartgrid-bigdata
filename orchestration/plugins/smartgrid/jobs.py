"""Catalogue des jobs appelés par Airflow (contrat C-05) et construction de leurs commandes.

Chaque job est une commande en ligne (`python -m ...`) qui respecte les codes de retour du
projet : 0 succès, 1 erreur technique, 2 contrôle qualité ou métier en échec.

Configuration (variables d'environnement du conteneur Airflow, déclarées par A, C-01 et C-05) :
- SMARTGRID_EXEC_PREFIX : préfixe des jobs Spark de B, par exemple
  `docker exec -w /work smartgrid-spark-1` (plan B). Vide : exécution dans le conteneur Airflow.
- SMARTGRID_CMD_<JOB> : commande complète d'un job de A (C-05), par exemple
  `SMARTGRID_CMD_BRONZE="docker exec -w /work smartgrid-spark-1 python -m lakehouse.bronze.ingerer"`.
  Les arguments de fenêtre sont ajoutés automatiquement.
- SMARTGRID_CHEMIN_GOLD (défaut `s3a://lake/gold`) et SMARTGRID_CHEMIN_SILVER (défaut
  `s3a://lake/silver`) : tables Delta lues et écrites par les jobs de B.

Il n'y a pas de mode simulé : un job de A sans commande fait échouer la tâche.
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
    module: str | None = (
        None  # None : commande fournie par A (C-05, SMARTGRID_CMD_<JOB>)
    )
    arguments: tuple[str, ...] = ()
    fenetre: bool = True  # ajoute --date-debut et --date-fin


JOBS: dict[str, Job] = {
    j.nom: j
    for j in (
        Job("bronze", "A", "Charge les nouveaux messages Kafka dans bronze_* (C-05)"),
        Job("ingestion_verifier", "A", "Vérifie que Bronze est fidèle à Kafka (C-05)"),
        Job("silver", "A", "Nettoie et pseudonymise vers silver_* (C-05)"),
        Job("qualite_silver", "A", "Contrôles Great Expectations sur silver_* (C-05)"),
        Job(
            "rejeu",
            "A",
            "Rejoue le journal Kafka vers Bronze et Silver (Kappa, C-05)",
            fenetre=True,
        ),
        Job(
            "gold",
            "B",
            "Construit la Gold et le cube sur la fenêtre, avec contrôles",
            "analytics.build",
            (
                "--source",
                "silver",
                "--chemin-silver",
                "{chemin_silver}",
                "--sortie",
                "delta",
                "--chemin-delta",
                "{chemin_delta}",
            ),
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


def construire_commande(
    nom: str, fenetre: Fenetre, env: Mapping[str, str] | None = None
) -> list[str]:
    """Commande (argv) du job. Lève RuntimeError si A n'a pas fourni la commande d'un de ses jobs."""
    env = env if env is not None else os.environ
    job = JOBS[nom]
    surcharge = env.get(f"SMARTGRID_CMD_{nom.upper()}", "").strip()
    if surcharge:
        base = shlex.split(surcharge)
    elif job.module:
        base = ["python", "-m", job.module]
    else:
        raise RuntimeError(
            f"job {nom} : aucune commande. A doit la fournir dans C-05 "
            f"(variable SMARTGRID_CMD_{nom.upper()})"
        )

    valeurs = {
        "chemin_delta": env.get("SMARTGRID_CHEMIN_GOLD", "s3a://lake/gold"),
        "chemin_silver": env.get("SMARTGRID_CHEMIN_SILVER", "s3a://lake/silver"),
        "debut": fenetre.debut_str,
        "fin": fenetre.fin_str,
    }
    argv = base + [a.format(**valeurs) for a in job.arguments]
    if job.fenetre:
        argv += ["--date-debut", fenetre.debut_str, "--date-fin", fenetre.fin_str]
    if surcharge:
        return argv  # commande complète fournie par A : pas de préfixe
    return shlex.split(env.get("SMARTGRID_EXEC_PREFIX", "")) + argv
