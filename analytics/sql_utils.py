"""Chargement et paramétrage des fichiers SQL."""

from __future__ import annotations

import re
from pathlib import Path
from string import Template

_MARQUEUR_NOM = re.compile(r"^--\s*nom:\s*(\w+)\s*$", re.MULTILINE)


def rendre(chemin: Path, variables: dict[str, str]) -> str:
    """Lit un fichier SQL et remplace les ${variables}.

    Lève KeyError si une variable du fichier n'est pas fournie.
    """
    return Template(chemin.read_text(encoding="utf-8")).substitute(variables)


def requetes_nommees(texte: str) -> dict[str, str]:
    """Découpe un fichier contenant plusieurs requêtes précédées de `-- nom: <id>`."""
    morceaux = _MARQUEUR_NOM.split(texte)
    # morceaux = [préambule, nom1, requête1, nom2, requête2, ...]
    return {
        morceaux[i]: morceaux[i + 1].strip().rstrip(";").strip()
        for i in range(1, len(morceaux), 2)
    }
