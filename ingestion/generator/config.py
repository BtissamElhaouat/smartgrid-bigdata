from dataclasses import dataclass
from datetime import date
from pathlib import Path

import yaml


@dataclass(frozen=True)
class Config:
    graine: int
    postes: int
    compteurs: int
    repartition: dict
    debut: date
    fin: date
    taux: dict
    dossier_donnees: Path


def load_config(path: str | Path, **overrides) -> Config:
    values = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    values.update(overrides)
    values["dossier_donnees"] = Path(values["dossier_donnees"])
    cfg = Config(**values)
    if not 1 <= cfg.postes <= cfg.compteurs:
        raise ValueError("il faut au moins un poste et au moins un compteur par poste")
    if any(t < 0 for t in cfg.taux.values()) or sum(cfg.taux.values()) >= 1:
        raise ValueError("les taux d'anomalies doivent être positifs, de somme < 1")
    if abs(sum(cfg.repartition.values()) - 1) > 1e-9:
        raise ValueError("la répartition des profils doit totaliser 1")
    if cfg.debut > cfg.fin:
        raise ValueError("debut doit précéder fin")
    return cfg
