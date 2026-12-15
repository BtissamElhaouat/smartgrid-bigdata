"""Catalogue de données : chargement, règles de gouvernance et page Markdown.

    python -m governance.catalogue             # vérifie les règles et régénère catalogue.md
    python -m governance.catalogue --verifier  # vérifie seulement (pour la CI ou Airflow)

Codes de retour : 0 conforme, 1 erreur technique, 2 règle de gouvernance violée.
"""

from __future__ import annotations

import argparse
import logging
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

LOG = logging.getLogger("governance.catalogue")
DOSSIER = Path(__file__).resolve().parent
FICHIER = DOSSIER / "catalogue.yaml"
PAGE = DOSSIER / "catalogue.md"

COUCHES = ("source", "bronze", "silver", "gold", "ml")
PREFIXES = {"bronze": "bronze_", "silver": "silver_", "gold": "gold_", "ml": "ml_"}
PERSONNELLES = frozenset({"pii", "pseudonyme", "indirect"})
NIVEAU_CLIENT = frozenset({"pii", "pseudonyme"})
COUCHES_PII = frozenset({"source", "bronze"})


@dataclass(frozen=True)
class Table:
    nom: str
    couche: str
    proprietaire: str
    description: str
    colonnes: dict[str, str]
    sources: tuple[str, ...] = ()
    contrat: str | None = None
    traitement: str | None = None
    effacement: dict[str, Any] | None = None
    seuil_k: dict[str, Any] | None = None
    conservation: str | None = None  # justification d'une table client conservée

    def sensibles(self, niveaux: frozenset[str]) -> list[str]:
        return [c for c, s in self.colonnes.items() if s in niveaux]


@dataclass
class Catalogue:
    sensibilites: tuple[str, ...]
    traitements: dict[str, str]
    tables: list[Table] = field(default_factory=list)

    def table(self, nom: str) -> Table:
        for t in self.tables:
            if t.nom == nom:
                return t
        raise KeyError(nom)


def charger(chemin: Path = FICHIER) -> Catalogue:
    brut = yaml.safe_load(chemin.read_text(encoding="utf-8"))
    tables = [
        Table(
            nom=t["nom"],
            couche=t["couche"],
            proprietaire=t["proprietaire"],
            description=" ".join(str(t.get("description", "")).split()),
            colonnes=dict(t.get("colonnes") or {}),
            sources=tuple(t.get("sources") or ()),
            contrat=t.get("contrat"),
            traitement=t.get("traitement"),
            effacement=t.get("effacement"),
            seuil_k=t.get("seuil_k"),
            conservation=t.get("conservation"),
        )
        for t in brut["tables"]
    ]
    return Catalogue(tuple(brut["sensibilites"]), dict(brut["traitements"]), tables)


def verifier(cat: Catalogue) -> list[str]:
    """Liste des violations des règles de gouvernance (vide si conforme)."""
    erreurs: list[str] = []
    noms = [t.nom for t in cat.tables]
    for doublon in sorted({n for n in noms if noms.count(n) > 1}):
        erreurs.append(f"{doublon} : table déclarée plusieurs fois")
    connues = set(noms)

    for t in cat.tables:
        ici = f"{t.nom}"
        if t.couche not in COUCHES:
            erreurs.append(f"{ici} : couche inconnue {t.couche!r}")
        elif t.couche in PREFIXES and not t.nom.startswith(PREFIXES[t.couche]):
            erreurs.append(
                f"{ici} : le nom doit commencer par {PREFIXES[t.couche]} (CLAUDE.md § 4.1)"
            )
        if t.proprietaire not in ("A", "B"):
            erreurs.append(f"{ici} : propriétaire {t.proprietaire!r} (A ou B attendu)")
        if not t.colonnes:
            erreurs.append(f"{ici} : aucune colonne décrite")
        for col, sens in t.colonnes.items():
            if sens not in cat.sensibilites:
                erreurs.append(f"{ici}.{col} : sensibilité inconnue {sens!r}")
            if sens == "pii" and t.couche not in COUCHES_PII:
                erreurs.append(
                    f"{ici}.{col} : donnée personnelle EN CLAIR interdite après la Bronze "
                    "(pseudonymiser en Silver)"
                )
            if (sens == "pseudonyme") != col.endswith("_pseudo_id"):
                erreurs.append(
                    f"{ici}.{col} : une colonne pseudonymisée se nomme <entite>_pseudo_id, "
                    "et réciproquement (CLAUDE.md § 4.1)"
                )
        for src in t.sources:
            if src not in connues:
                erreurs.append(
                    f"{ici} : source {src!r} absente du catalogue (lignage rompu)"
                )
        if t.sensibles(PERSONNELLES):
            if not t.traitement:
                erreurs.append(
                    f"{ici} : données personnelles sans traitement du registre RGPD"
                )
            elif t.traitement not in cat.traitements:
                erreurs.append(f"{ici} : traitement {t.traitement} absent du registre")
        if t.sensibles(NIVEAU_CLIENT) and t.couche != "source":
            if not t.effacement and not t.conservation:
                erreurs.append(
                    f"{ici} : table au niveau client sans règle d'effacement"
                )
            if t.effacement and t.conservation:
                erreurs.append(f"{ici} : effacement et conservation sont incompatibles")
        if t.effacement and "predicat" not in t.effacement:
            erreurs.append(f"{ici} : règle d'effacement sans prédicat")
        if t.seuil_k and t.seuil_k.get("colonne") not in t.colonnes:
            erreurs.append(f"{ici} : la colonne du seuil k n'existe pas")
    return erreurs


ICONES = {
    "pii": "🔴 pii",
    "pseudonyme": "🟠 pseudonyme",
    "indirect": "🟡 indirect",
    "agrege": "🟢 agrégé",
    "reference": "⚪ référence",
    "technique": "⚙️ technique",
}


def _id_mermaid(nom: str) -> str:
    return nom.replace(".", "_")


def page_markdown(cat: Catalogue) -> str:
    l: list[str] = [
        "# Catalogue des données",
        "",
        (
            "> Page **générée** par `python -m governance.catalogue` à partir de "
            "[catalogue.yaml](catalogue.yaml). Ne pas la modifier à la main."
        ),
        "",
        (
            "Sensibilité : 🔴 donnée personnelle directe · 🟠 pseudonyme · 🟡 rattachable à un "
            "client · 🟢 agrégat · ⚪ référence · ⚙️ technique."
        ),
        "",
        "## Lignage",
        "",
        "```mermaid",
        "flowchart LR",
    ]
    for couche in COUCHES:
        l.append(f"  subgraph {couche}")
        for t in cat.tables:
            if t.couche == couche:
                pastille = "🔴 " if t.sensibles(frozenset({"pii"})) else ""
                l.append(f'    {_id_mermaid(t.nom)}["{pastille}{t.nom}"]')
        l.append("  end")
    for t in cat.tables:
        for src in t.sources:
            l.append(f"  {_id_mermaid(src)} --> {_id_mermaid(t.nom)}")
    l += ["```", "", "## Tables", ""]
    l += [
        "| Table | Couche | Propriétaire | Contrat | Traitement RGPD | Effacement | Description |",
        "|---|---|---|---|---|---|---|",
    ]
    for t in cat.tables:
        eff = f"oui ({t.effacement.get('par', '?')})" if t.effacement else ""
        l.append(
            f"| `{t.nom}` | {t.couche} | "
            f"{t.proprietaire} | {t.contrat or ''} | {t.traitement or ''} | {eff} | "
            f"{t.description} |"
        )
    for couche in COUCHES:
        l += ["", f"## Couche {couche}"]
        for t in cat.tables:
            if t.couche != couche:
                continue
            l += ["", f"### {t.nom}", "", t.description, ""]
            if t.sources:
                l.append("Sources : " + ", ".join(f"`{s}`" for s in t.sources) + "  ")
            if t.traitement:
                l.append(
                    f"Traitement : {t.traitement} ({cat.traitements.get(t.traitement, '?')})  "
                )
            if t.effacement:
                l.append(
                    f"Effacement (par {t.effacement.get('par', '?')}) : `{t.effacement['predicat']}`  "
                )
            if t.conservation:
                l.append(f"Conservée malgré l'effacement : {t.conservation}  ")
            if t.seuil_k:
                l.append(
                    f"Seuil k : afficher seulement si `{t.seuil_k['colonne']}` ≥ {t.seuil_k['minimum']}  "
                )
            l += ["", "| Colonne | Sensibilité |", "|---|---|"]
            l += [f"| `{c}` | {ICONES.get(s, s)} |" for c, s in t.colonnes.items()]
    l += ["", "## Traitements du registre RGPD", ""]
    l += [f"- **{k}** : {v}" for k, v in cat.traitements.items()]
    return "\n".join(l) + "\n"


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO, format="%(levelname)s %(name)s : %(message)s"
    )
    p = argparse.ArgumentParser(description="Vérifie le catalogue et génère sa page.")
    p.add_argument("--catalogue", type=Path, default=FICHIER)
    p.add_argument("--page", type=Path, default=PAGE)
    p.add_argument("--verifier", action="store_true", help="ne régénère pas la page")
    args = p.parse_args(argv)
    try:
        cat = charger(args.catalogue)
    except (OSError, KeyError, yaml.YAMLError) as exc:
        LOG.error("catalogue illisible : %s", exc)
        return 1
    erreurs = verifier(cat)
    for e in erreurs:
        LOG.error("règle violée : %s", e)
    if not args.verifier:
        args.page.write_text(page_markdown(cat), encoding="utf-8", newline="\n")
        LOG.info("page écrite : %s", args.page)
    LOG.info("%d table(s), %d violation(s)", len(cat.tables), len(erreurs))
    return 2 if erreurs else 0


if __name__ == "__main__":
    sys.exit(main())
