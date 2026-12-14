"""Injection des anomalies. La vérité sert à vérifier Silver, jamais à alimenter la chaîne."""

from datetime import date

import numpy as np
import pandas as pd

from .config import Config
from .readings import STEP

KINDS = ("manquant", "doublon", "retard", "index_incoherent", "pic")


def inject(df: pd.DataFrame, cfg: Config, day: date):
    """Renvoie (lignes émises triées par heure d'envoi, vérité)."""
    rng = np.random.default_rng([cfg.graine, 20, day.toordinal()])
    counts = [round(cfg.taux[kind] * len(df)) for kind in KINDS]
    picked = rng.choice(len(df), sum(counts), replace=False)
    rows = dict(zip(KINDS, np.split(picked, np.cumsum(counts)[:-1])))
    out = df.reset_index(drop=True).copy()

    late = rows["retard"]
    delay = pd.to_timedelta(rng.integers(3600, 48 * 3600, len(late)), unit="s")
    out.loc[late, "emission_ts"] = out.mesure_ts.iloc[late].array + STEP + delay

    bad = rows["index_incoherent"]
    index = out.index_kwh.to_numpy()[bad]
    lower = (
        index - out.puissance_kw.to_numpy()[bad] * 0.25 - rng.uniform(1, 50, len(bad))
    )
    out.loc[bad, "index_kwh"] = np.where(
        np.arange(len(bad)) % 2 == 0, -index, lower
    ).round(3)

    spikes = rows["pic"]
    factor = rng.uniform(3, 6, len(spikes))
    out.loc[spikes, "puissance_kw"] = (
        out.puissance_kw.to_numpy()[spikes] * factor
    ).round(3)

    truth = pd.concat(
        [
            df.iloc[rows[kind]][["compteur_id", "mesure_ts"]].assign(type_anomalie=kind)
            for kind in KINDS
        ],
        ignore_index=True,
    )
    emitted = pd.concat([out.drop(index=rows["manquant"]), out.iloc[rows["doublon"]]])
    return emitted.sort_values(
        ["emission_ts", "compteur_id"], kind="stable", ignore_index=True
    ), truth
