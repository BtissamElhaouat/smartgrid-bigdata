"""Exécution d'un job et traduction de son code de retour pour Airflow.

- 0 : succès.
- 2 : contrôle qualité ou métier en échec. Réessayer ne changerait rien : la tâche échoue
  **sans nouvelle tentative** (AirflowFailException).
- autre : erreur technique (réseau, mémoire…). La tâche échoue et Airflow **réessaie**
  selon `retries` (AirflowException).
"""

from __future__ import annotations

import logging
import subprocess
from collections.abc import Sequence

try:  # Airflow 3
    from airflow.sdk.exceptions import AirflowException, AirflowFailException
except ImportError:
    try:  # Airflow 2
        from airflow.exceptions import AirflowException, AirflowFailException
    except ImportError:  # Airflow absent : tests unitaires hors conteneur

        class AirflowException(Exception):  # type: ignore[no-redef]
            """Remplaçant hors Airflow."""

        class AirflowFailException(AirflowException):  # type: ignore[no-redef]
            """Remplaçant hors Airflow."""


LOG = logging.getLogger("smartgrid.execution")
CODE_CONTROLE = 2


class EchecControle(AirflowFailException):
    """Code 2 : contrôle en échec, pas de nouvelle tentative."""


class EchecTechnique(AirflowException):
    """Code 1 ou autre : erreur technique, Airflow réessaie."""


def executer(argv: Sequence[str], cwd: str | None = None) -> None:
    """Lance la commande, recopie sa sortie dans le journal de la tâche, traduit le code."""
    LOG.info("commande : %s", " ".join(argv))
    with subprocess.Popen(
        list(argv),
        cwd=cwd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        encoding="utf-8",
        errors="replace",
    ) as proc:
        assert proc.stdout is not None
        for ligne in proc.stdout:
            LOG.info("%s", ligne.rstrip())
        code = proc.wait()
    if code == 0:
        LOG.info("succès (code 0)")
        return
    if code == CODE_CONTROLE:
        raise EchecControle(
            "contrôle qualité ou métier en échec (code 2) : pas de nouvelle tentative"
        )
    raise EchecTechnique(f"erreur technique (code {code}) : Airflow va réessayer")
