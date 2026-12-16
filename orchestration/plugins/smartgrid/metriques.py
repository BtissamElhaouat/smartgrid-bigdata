"""Métriques de supervision (contrat C-06) : format Prometheus et envoi au Pushgateway.

Aucune dépendance hors bibliothèque standard : ce module tourne aussi bien dans le
conteneur Airflow que dans le conteneur Spark. Si SMARTGRID_PUSHGATEWAY_URL n'est pas
défini, les métriques sont seulement écrites dans le journal.

Règle C-06 : labels à faible cardinalité uniquement (pas de poste ni de client en label).
"""

from __future__ import annotations

import logging
import math
import os
import time
import urllib.parse
import urllib.request
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any

LOG = logging.getLogger("smartgrid.metriques")
PREFIXE = "smartgrid_"
LABELS_INTERDITS = frozenset(
    {"poste_id", "compteur_id", "client_id", "client_pseudo_id", "poste_pseudo_id"}
)


@dataclass(frozen=True)
class Metrique:
    nom: str
    valeur: float
    labels: Mapping[str, str] = field(default_factory=dict)
    aide: str = ""

    def __post_init__(self) -> None:
        if not self.nom.startswith(PREFIXE):
            raise ValueError(
                f"{self.nom} : les métriques C-06 commencent par {PREFIXE}"
            )
        interdits = LABELS_INTERDITS & set(self.labels)
        if interdits:
            raise ValueError(
                f"{self.nom} : labels interdits par C-06 : {sorted(interdits)}"
            )


def _echapper(valeur: str) -> str:
    return valeur.replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')


def _nombre(valeur: float) -> str:
    if math.isnan(valeur):
        return "NaN"
    if math.isinf(valeur):
        return "+Inf" if valeur > 0 else "-Inf"
    return repr(float(valeur))


def format_exposition(metriques: Iterable[Metrique]) -> str:
    """Format texte Prometheus 0.0.4, une famille (HELP, TYPE) par nom de métrique."""
    familles: dict[str, list[Metrique]] = {}
    for m in metriques:
        familles.setdefault(m.nom, []).append(m)
    lignes: list[str] = []
    for nom, serie in familles.items():
        aide = next((m.aide for m in serie if m.aide), nom)
        lignes += [f"# HELP {nom} {aide}", f"# TYPE {nom} gauge"]
        for m in serie:
            labels = ",".join(
                f'{k}="{_echapper(str(v))}"' for k, v in sorted(m.labels.items())
            )
            lignes.append(
                f"{nom}{{{labels}}} {_nombre(m.valeur)}"
                if labels
                else f"{nom} {_nombre(m.valeur)}"
            )
    return "\n".join(lignes) + "\n"


def url_groupe(base: str, job: str, groupe: Mapping[str, str]) -> str:
    chemin = "/metrics/job/" + urllib.parse.quote(job, safe="")
    for k, v in groupe.items():
        chemin += f"/{urllib.parse.quote(k, safe='')}/{urllib.parse.quote(v, safe='')}"
    return base.rstrip("/") + chemin


def pousser(
    metriques: list[Metrique],
    job: str,
    groupe: Mapping[str, str] | None = None,
    url: str | None = None,
    delai_s: float = 5.0,
) -> bool:
    """Envoie au Pushgateway (POST : remplace seulement les métriques de même nom du groupe).

    Renvoie False si l'envoi n'a pas eu lieu. Ne lève jamais d'exception : la supervision
    ne doit pas faire échouer le pipeline qu'elle observe.
    """
    texte = format_exposition(metriques)
    url = (
        url
        if url is not None
        else os.environ.get("SMARTGRID_PUSHGATEWAY_URL")
        or os.environ.get("PUSHGATEWAY_URL", "")
    )
    if not url:
        LOG.info("SMARTGRID_PUSHGATEWAY_URL absent : métriques non envoyées\n%s", texte)
        return False
    cible = url_groupe(url, job, groupe or {})
    requete = urllib.request.Request(
        cible,
        data=texte.encode("utf-8"),
        method="POST",
        headers={"Content-Type": "text/plain; version=0.0.4; charset=utf-8"},
    )
    try:
        with urllib.request.urlopen(requete, timeout=delai_s) as rep:
            ok = 200 <= rep.status < 300
    except OSError as exc:
        LOG.warning("Pushgateway injoignable (%s) : %s", cible, exc)
        return False
    LOG.info("%d métrique(s) envoyée(s) à %s", len(metriques), cible)
    return ok


# --- Rappels Airflow : état des tâches -------------------------------------------------


def metriques_tache(
    dag_id: str, task_id: str, succes: bool, duree_s: float | None, fin_s: float
) -> list[Metrique]:
    labels = {"dag_id": dag_id, "task_id": task_id}
    resultat = [
        Metrique(
            "smartgrid_job_last_status",
            1.0 if succes else 0.0,
            labels,
            "État de la dernière exécution (1 succès, 0 échec)",
        )
    ]
    if duree_s is not None:
        resultat.append(
            Metrique(
                "smartgrid_job_duration_seconds",
                duree_s,
                labels,
                "Durée de la dernière exécution",
            )
        )
    if succes:
        resultat.append(
            Metrique(
                "smartgrid_job_last_success_timestamp_seconds",
                fin_s,
                labels,
                "Fin du dernier succès (epoch)",
            )
        )
    return resultat


def _publier_etat(context: Mapping[str, Any], succes: bool) -> None:
    ti = context.get("ti") or context.get("task_instance")
    dag_id = getattr(ti, "dag_id", None) or str(context.get("dag").dag_id)  # type: ignore[union-attr]
    task_id = getattr(ti, "task_id", "inconnue")
    duree = getattr(ti, "duration", None)
    debut = getattr(ti, "start_date", None)
    if duree is None and debut is not None:
        duree = time.time() - debut.timestamp()
    pousser(
        metriques_tache(dag_id, task_id, succes, duree, time.time()),
        job="airflow",
        groupe={"dag_id": dag_id, "task_id": task_id},
    )


def rappel_succes(context: Mapping[str, Any]) -> None:
    try:
        _publier_etat(context, True)
    except Exception:
        LOG.exception("publication de l'état de la tâche impossible")


def rappel_echec(context: Mapping[str, Any]) -> None:
    try:
        _publier_etat(context, False)
    except Exception:
        LOG.exception("publication de l'état de la tâche impossible")
