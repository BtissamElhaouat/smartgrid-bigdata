"""Historique : un fichier Parquet par mois, la vérité des anomalies et l'état de reprise."""

import json
import shutil
from datetime import timedelta
from itertools import groupby

import pandas as pd

from .anomalies import inject
from .config import Config
from .readings import STEP, generate_day, initial_index
from .reference import build_reference, meter_attributes


def save_state(cfg: Config, day, index_start, last_slot, pending=()) -> None:
    state = {
        "day": day.isoformat(),
        "index_start": [float(x) for x in index_start],
        "last_slot": last_slot.isoformat(),
        "pending": list(pending),
    }
    path = cfg.dossier_donnees / "etat.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(state), encoding="utf-8")
    temporary.replace(path)


def run_history(cfg: Config) -> int:
    attrs = meter_attributes(cfg, build_reference(cfg))
    history, truth_dir = (
        cfg.dossier_donnees / "historique",
        cfg.dossier_donnees / "verite",
    )
    shutil.rmtree(history, ignore_errors=True)
    shutil.rmtree(truth_dir, ignore_errors=True)
    shutil.rmtree(cfg.dossier_donnees / "direct", ignore_errors=True)
    (cfg.dossier_donnees / "etat.json").unlink(missing_ok=True)

    index = initial_index(cfg, attrs)
    days = [
        cfg.debut + timedelta(days=i) for i in range((cfg.fin - cfg.debut).days + 1)
    ]
    truths, written = [], 0
    for month, month_days in groupby(days, key=lambda d: f"{d:%Y-%m}"):
        frames = []
        for day in month_days:
            clean, index = generate_day(cfg, attrs, day, index)
            emitted, truth = inject(clean, cfg, day)
            frames.append(emitted)
            truths.append(truth)
        folder = history / f"mois={month}"
        folder.mkdir(parents=True)
        readings = pd.concat(frames, ignore_index=True)
        readings.to_parquet(folder / "releve.parquet", index=False)
        written += len(readings)

    truth_dir.mkdir(parents=True)
    pd.concat(truths, ignore_index=True).to_parquet(
        truth_dir / "anomalies.parquet", index=False
    )
    resume = cfg.fin + timedelta(days=1)
    save_state(cfg, resume, index, pd.Timestamp(resume, tz="UTC") - STEP)
    return written
