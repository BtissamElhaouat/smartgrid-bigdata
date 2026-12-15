"""Publication des métriques des jobs de A vers le Prometheus Pushgateway.

Les jobs de A (Bronze, Silver, contrôles) sont des programmes courts : ils poussent leurs mesures
au Pushgateway (`PUSHGATEWAY_URL`), que Prometheus relève et que Grafana affiche (phase 8).

Les noms commencent par `smartgrid_bronze_` ou `smartgrid_silver_`, donc ne se mélangent pas à ceux
de B (C-06 : `smartgrid_job_*`, `smartgrid_table_*`, `smartgrid_model_*`). Les labels restent peu
nombreux (table, motif, suite) : jamais de `compteur_id` ni de `client_pseudo_id`.

Publier ne doit jamais faire échouer un job : sans Pushgateway (profil `supervision` absent), on
avertit sur la sortie d'erreur et on continue.
"""

from __future__ import annotations

import os
import re
import sys
import urllib.error
import urllib.request

Mesure = tuple[str, float, dict[str, str]]
NOM_VALIDE = re.compile(r"^[a-z_][a-z0-9_]*$")


def _echapper(valeur: str) -> str:
    return valeur.replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')


def formater(mesures: list[Mesure]) -> str:
    """Texte au format d'exposition Prometheus (une ligne par mesure, avec son `# TYPE`)."""
    lignes, vus = [], set()
    for nom, valeur, labels in mesures:
        if not NOM_VALIDE.match(nom):
            raise ValueError(f"nom de métrique invalide : {nom}")
        if nom not in vus:
            lignes.append(f"# TYPE {nom} gauge")
            vus.add(nom)
        etiquettes = ",".join(
            f'{k}="{_echapper(str(v))}"' for k, v in sorted(labels.items())
        )
        lignes.append(
            f"{nom}{{{etiquettes}}} {float(valeur)}"
            if etiquettes
            else f"{nom} {float(valeur)}"
        )
    return "\n".join(lignes) + "\n"


def pousser(job: str, mesures: list[Mesure], url: str | None = None) -> bool:
    """Remplace les mesures du groupe `job` dans le Pushgateway. Rend False si l'envoi échoue."""
    adresse = url or os.environ.get("PUSHGATEWAY_URL")
    if not adresse:
        return False
    requete = urllib.request.Request(
        f"{adresse.rstrip('/')}/metrics/job/{job}",
        data=formater(mesures).encode(),
        method="PUT",
        headers={"Content-Type": "text/plain; version=0.0.4"},
    )
    try:
        with urllib.request.urlopen(requete, timeout=5):
            return True
    except (urllib.error.URLError, OSError) as erreur:
        print(f"avertissement : métriques non publiées ({erreur})", file=sys.stderr)
        return False
