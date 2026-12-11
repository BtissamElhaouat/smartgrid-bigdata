"""Tables de référence (source du CDC). Toutes les identités sont fictives."""

from datetime import timedelta

import numpy as np
import pandas as pd

from .config import Config
from .load import expected_power

FIRST_NAMES = [
    "Amine",
    "Sara",
    "Youssef",
    "Salma",
    "Mehdi",
    "Khadija",
    "Omar",
    "Imane",
    "Hicham",
    "Nadia",
    "Karim",
    "Fatima",
    "Rachid",
    "Hajar",
    "Anas",
    "Zineb",
    "Soufiane",
    "Meryem",
    "Adil",
    "Laila",
]
LAST_NAMES = [
    "Alaoui",
    "Benali",
    "Chraibi",
    "Daoudi",
    "El Fassi",
    "Filali",
    "Guessous",
    "Hamdaoui",
    "Idrissi",
    "Jabri",
    "Kettani",
    "Lahlou",
    "Mansouri",
    "Naciri",
    "Ouazzani",
    "Rahmouni",
    "Sefrioui",
    "Tazi",
]
SECTORS = [
    "Maarif",
    "Anfa",
    "Sidi Maarouf",
    "Ain Chock",
    "Hay Hassani",
    "Sidi Bernoussi",
    "Ain Sebaa",
    "Hay Mohammadi",
    "Derb Sultan",
    "Mers Sultan",
]
BASE_KW = {
    "residentiel": (1.0, 0.35),
    "commercial": (6.0, 0.40),
    "industriel": (30.0, 0.30),
}
SUBSCRIBED_KVA = np.array([3, 6, 9, 12, 18, 24, 36, 60, 100, 160, 250, 400])
INTERVENTION_TYPES = ["installation", "maintenance", "releve_manuel", "panne"]
# Centres approximatifs des quartiers (latitude, longitude), pour la carte Power BI.
COORDINATES = {
    "Maarif": (33.573, -7.638),
    "Anfa": (33.595, -7.665),
    "Sidi Maarouf": (33.521, -7.645),
    "Ain Chock": (33.537, -7.588),
    "Hay Hassani": (33.556, -7.682),
    "Sidi Bernoussi": (33.610, -7.500),
    "Ain Sebaa": (33.609, -7.534),
    "Hay Mohammadi": (33.586, -7.558),
    "Derb Sultan": (33.569, -7.598),
    "Mers Sultan": (33.581, -7.614),
}


def _rng(cfg: Config, stream: int) -> np.random.Generator:
    return np.random.default_rng([cfg.graine, stream])


def _profiles(cfg: Config) -> np.ndarray:
    others = {
        name: round(cfg.compteurs * cfg.repartition[name])
        for name in ("commercial", "industriel")
    }
    types = ["residentiel"] * (cfg.compteurs - sum(others.values()))
    for name, count in others.items():
        types += [name] * count
    return _rng(cfg, 1).permutation(types)


def _base_kw(cfg: Config, profiles: np.ndarray) -> np.ndarray:
    noise = _rng(cfg, 2).standard_normal(len(profiles))
    return np.array(
        [BASE_KW[p][0] * np.exp(BASE_KW[p][1] * z) for p, z in zip(profiles, noise)]
    ).round(3)


def _capacities(cfg: Config, profiles, base_kw, poste_of) -> np.ndarray:
    """Environ 15 % des postes dépassent leur capacité en kW sur la période générée."""
    days = pd.date_range(cfg.debut, cfg.fin, freq="D", tz="UTC")
    peaks = np.zeros(cfg.postes)
    for offset in range(0, len(days), 28):
        block = days[offset : offset + 28]
        slots = pd.date_range(block[0], periods=len(block) * 96, freq="15min")
        power = expected_power(profiles, base_kw, slots)
        for i in range(cfg.postes):
            peaks[i] = max(peaks[i], power[:, poste_of == i].sum(axis=1).max())
    capacity = peaks / 0.9 * 1.25
    count = max(1, round(0.15 * cfg.postes))
    overloaded = _rng(cfg, 3).choice(cfg.postes, count, replace=False)
    capacity[overloaded] = peaks[overloaded] / (0.9 * 1.08)
    return capacity.round(1)


def build_reference(cfg: Config) -> dict:
    n = cfg.compteurs
    rng = _rng(cfg, 4)
    profiles = _profiles(cfg)
    base_kw = _base_kw(cfg, profiles)
    poste_of = np.arange(n) % cfg.postes
    poste_ids = np.array([f"PST-{i + 1:03d}" for i in range(cfg.postes)])
    sectors = [SECTORS[i % len(SECTORS)] for i in range(cfg.postes)]

    poste = pd.DataFrame(
        {
            "poste_id": poste_ids,
            "poste_nom": [f"Poste {s} {i + 1}" for i, s in enumerate(sectors)],
            "secteur": sectors,
            "capacite_kva": _capacities(cfg, profiles, base_kw, poste_of),
            "latitude": [
                round(COORDINATES[s][0] + rng.uniform(-0.004, 0.004), 5)
                for s in sectors
            ],
            "longitude": [
                round(COORDINATES[s][1] + rng.uniform(-0.004, 0.004), 5)
                for s in sectors
            ],
            "date_mise_service": [
                cfg.debut - timedelta(days=int(d))
                for d in rng.integers(1500, 6000, cfg.postes)
            ],
        }
    )

    first = rng.choice(FIRST_NAMES, n)
    last = rng.choice(LAST_NAMES, n)
    client_ids = [f"CLI-{i + 1:06d}" for i in range(n)]
    client = pd.DataFrame(
        {
            "client_id": client_ids,
            "prenom": first,
            "nom": last,
            "cin": [f"ZZ{x:06d}" for x in rng.choice(1_000_000, n, replace=False)],
            "adresse": [
                f"{rng.integers(1, 200)}, rue fictive {rng.integers(1, 60)}, {sectors[p]}, Casablanca"
                for p in poste_of
            ],
            "telephone": [f"+212600{x:06d}" for x in rng.integers(0, 1_000_000, n)],
            "email": [
                f"{f}.{l}.{i + 1}@example.com".lower().replace(" ", "")
                for i, (f, l) in enumerate(zip(first, last))
            ],
            "type_client": profiles,
        }
    )

    starts = [cfg.debut - timedelta(days=int(d)) for d in rng.integers(30, 1500, n)]
    contrat_ids = [f"CTR-{i + 1:06d}" for i in range(n)]
    contrat = pd.DataFrame(
        {
            "contrat_id": contrat_ids,
            "client_id": client_ids,
            "puissance_souscrite_kva": SUBSCRIBED_KVA[
                np.minimum(
                    np.searchsorted(SUBSCRIBED_KVA, base_kw * 3),
                    len(SUBSCRIBED_KVA) - 1,
                )
            ],
            "date_debut": starts,
            "date_fin": [None] * n,
            "statut": "actif",
        }
    )

    compteur = pd.DataFrame(
        {
            "compteur_id": [f"CPT-{i + 1:06d}" for i in range(n)],
            "contrat_id": contrat_ids,
            "poste_id": poste_ids[poste_of],
            "date_mise_service": starts,
            "date_resiliation": [None] * n,
        }
    )

    count = max(1, n // 20)
    opened = [cfg.debut - timedelta(days=int(d)) for d in rng.integers(1, 90, count)]
    intervention = pd.DataFrame(
        {
            "intervention_id": [f"INT-{i + 1:06d}" for i in range(count)],
            "compteur_id": rng.choice(compteur.compteur_id, count, replace=False),
            "type_intervention": rng.choice(INTERVENTION_TYPES, count),
            "date_ouverture": opened,
            "date_cloture": [day + timedelta(days=1) for day in opened],
            "statut": "cloturee",
        }
    )

    return {
        "poste": poste,
        "client": client,
        "contrat": contrat,
        "compteur": compteur,
        "intervention": intervention,
    }


def meter_attributes(cfg: Config, ref: dict) -> pd.DataFrame:
    types = ref["client"].set_index("client_id").type_client
    client_of = ref["contrat"].set_index("contrat_id").client_id
    meters = ref["compteur"]
    type_client = types.loc[client_of.loc[meters.contrat_id]].to_numpy()
    return pd.DataFrame(
        {
            "compteur_id": meters.compteur_id,
            "poste_id": meters.poste_id,
            "type_client": type_client,
            "base_kw": _base_kw(cfg, type_client),
        }
    )
