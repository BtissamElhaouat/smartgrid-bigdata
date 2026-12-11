"""Signal de charge sans bruit : courbe journalière, saison et week-end."""

import numpy as np
import pandas as pd

LOCAL_TZ = "Africa/Casablanca"
SEASON_AMPLITUDE = {"residentiel": 1.0, "commercial": 0.8, "industriel": 0.4}
WEEKEND = {"residentiel": 1.08, "commercial": 0.6, "industriel": 0.5}


def _bump(x, center, width, period):
    distance = np.minimum(np.abs(x - center), period - np.abs(x - center))
    return np.exp(-0.5 * (distance / width) ** 2)


def _plateau(hour, begin, end):
    return 1 / (1 + np.exp(-3 * (hour - begin))) / (1 + np.exp(3 * (hour - end)))


def _daily(profile, hour):
    if profile == "residentiel":
        return (
            0.35 + 0.35 * _bump(hour, 7.5, 1.2, 24) + 1.0 * _bump(hour, 20.5, 1.8, 24)
        )
    if profile == "commercial":
        return 0.25 + 0.9 * _plateau(hour, 9, 19) + 0.1 * _bump(hour, 14, 2, 24)
    return 0.5 + 0.5 * _plateau(hour, 7, 19) + 0.05 * _bump(hour, 11, 2, 24)


def expected_power(
    profile: np.ndarray, base_kw: np.ndarray, slots_utc: pd.DatetimeIndex
) -> np.ndarray:
    """Puissance attendue en kW, de forme (créneaux, compteurs).

    Les créneaux sont des débuts de quart d'heure ; la courbe est évaluée au milieu.
    """
    local = (slots_utc + pd.Timedelta(minutes=7, seconds=30)).tz_convert(LOCAL_TZ)
    hour = local.hour.to_numpy() + local.minute.to_numpy() / 60
    day = local.day_of_year.to_numpy()
    weekend = local.day_of_week.to_numpy() >= 5
    season = 0.30 * _bump(day, 210, 35, 365) + 0.12 * _bump(day, 15, 30, 365)

    power = np.empty((len(slots_utc), len(base_kw)))
    for name in np.unique(profile):
        shape = (
            _daily(name, hour)
            * (1 + SEASON_AMPLITUDE[name] * season)
            * np.where(weekend, WEEKEND[name], 1.0)
        )
        mask = profile == name
        power[:, mask] = shape[:, None] * base_kw[mask]
    return power
