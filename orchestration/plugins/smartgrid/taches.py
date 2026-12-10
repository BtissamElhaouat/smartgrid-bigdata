"""Fonction appelée par chaque tâche des DAG : calcule la fenêtre, construit et lance le job."""

from __future__ import annotations

import logging
import os
from collections.abc import Mapping
from datetime import datetime
from typing import Any

from .execution import executer
from .jobs import construire_commande, fenetre_traitement

LOG = logging.getLogger("smartgrid.taches")
FENETRE_DEFAUT_H = 3


def fin_de_fenetre(context: Mapping[str, Any]) -> datetime | None:
    """Fin de l'intervalle traité. Airflow 3 peut ne pas en fournir pour un run manuel."""
    for cle in ("data_interval_end", "logical_date", "run_after"):
        valeur = context.get(cle)
        if valeur is not None:
            return valeur
    return None  # fenetre_traitement prend alors l'heure courante


def lancer_job(nom: str, **context: Any) -> None:
    params = context.get("params") or {}
    heures = int(params.get("fenetre_h", FENETRE_DEFAUT_H))
    fenetre = fenetre_traitement(fin_de_fenetre(context), heures)
    LOG.info("job %s, fenêtre [%s, %s[ UTC", nom, fenetre.debut_str, fenetre.fin_str)
    argv = construire_commande(nom, fenetre)
    if argv is None:
        LOG.warning(
            "job %s de A SIMULÉ : contrat C-05 non figé (SMARTGRID_MODE=mock). "
            "Rien n'est exécuté.",
            nom,
        )
        return
    executer(argv, cwd=os.environ.get("SMARTGRID_REPERTOIRE") or None)
