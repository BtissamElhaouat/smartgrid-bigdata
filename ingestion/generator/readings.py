"""Relevés propres d'une journée. L'historique et le direct passent par ici."""

from datetime import date

import numpy as np
import pandas as pd

from .config import Config
from .load import expected_power

SLOTS_PER_DAY = 96
STEP = pd.Timedelta(minutes=15)
NOISE_SIGMA = {"residentiel": 0.25, "commercial": 0.10, "industriel": 0.05}


def initial_index(cfg: Config, attrs: pd.DataFrame) -> np.ndarray:
    return (
        np.random.default_rng([cfg.graine, 11]).uniform(100, 20000, len(attrs)).round(3)
    )


def generate_day(cfg: Config, attrs: pd.DataFrame, day: date, index_start: np.ndarray):
    """Renvoie (relevés triés par créneau puis compteur, index en fin de journée).

    mesure_ts est le début de chaque pas de 15 min du jour UTC (00:00 à 23:45) ;
    index_kwh est l'index à la fin du pas, puissance_kw la moyenne sur le pas.
    """
    rng = np.random.default_rng([cfg.graine, 10, day.toordinal()])
    start = pd.Timestamp(day, tz="UTC")
    slots = pd.date_range(start, periods=SLOTS_PER_DAY, freq="15min")
    shape = (SLOTS_PER_DAY, len(attrs))

    sigma = attrs.type_client.map(NOISE_SIGMA).to_numpy()
    noise = np.exp(sigma * rng.standard_normal(shape) - sigma**2 / 2)
    power = (
        expected_power(attrs.type_client.to_numpy(), attrs.base_kw.to_numpy(), slots)
        * noise
    ).round(3)
    index = (np.asarray(index_start) + np.cumsum(power * 0.25, axis=0)).round(3)

    mesure_ts = slots.repeat(len(attrs))
    delay = pd.to_timedelta(
        rng.integers(1000, 30000, SLOTS_PER_DAY * len(attrs)), unit="ms"
    )
    df = pd.DataFrame(
        {
            "compteur_id": np.tile(attrs.compteur_id.to_numpy(), SLOTS_PER_DAY),
            "mesure_ts": mesure_ts,
            "emission_ts": mesure_ts + STEP + delay,
            "index_kwh": index.ravel(),
            "puissance_kw": power.ravel(),
            "tension_v": np.clip(rng.normal(220, 3, power.size), 205, 235).round(1),
        }
    )
    return df, index[-1]
