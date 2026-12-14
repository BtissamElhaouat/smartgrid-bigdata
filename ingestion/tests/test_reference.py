import numpy as np
import pandas as pd
import pytest

from ingestion.generator.config import load_config
from ingestion.generator.load import expected_power
from ingestion.generator.reference import build_reference
from ingestion.tests.conftest import CONFIG


def test_defaults_come_from_the_config_file():
    cfg = load_config(CONFIG)
    assert (cfg.postes, cfg.compteurs) == (20, 400)
    assert (str(cfg.debut), str(cfg.fin)) == ("2026-10-05", "2026-11-30")
    assert cfg.taux == {
        "manquant": 0.008,
        "doublon": 0.005,
        "retard": 0.005,
        "index_incoherent": 0.002,
        "pic": 0.001,
    }
    complet = load_config(CONFIG.replace("config.yaml", "config_complet.yaml"))
    assert (complet.compteurs, str(complet.debut), str(complet.fin)) == (
        1000,
        "2025-12-01",
        "2026-11-30",
    )


@pytest.mark.parametrize(
    "overrides",
    [
        {"compteurs": 3, "postes": 4},
        {
            "taux": {
                "manquant": 0.7,
                "doublon": 0.5,
                "retard": 0.0,
                "index_incoherent": 0.0,
                "pic": 0.0,
            }
        },
        {"repartition": {"residentiel": 0.5, "commercial": 0.1, "industriel": 0.1}},
    ],
)
def test_invalid_config_is_rejected(overrides):
    with pytest.raises(ValueError):
        load_config(CONFIG, **overrides)


def test_reference_is_reproducible(cfg):
    a, b = build_reference(cfg), build_reference(cfg)
    for name in a:
        pd.testing.assert_frame_equal(a[name], b[name])


def test_volumes_and_keys(ref):
    assert (
        len(ref["poste"]),
        len(ref["compteur"]),
        len(ref["client"]),
        len(ref["contrat"]),
    ) == (4, 40, 40, 40)
    assert ref["compteur"].compteur_id.is_unique
    assert ref["compteur"].poste_id.isin(ref["poste"].poste_id).all()
    assert ref["contrat"].client_id.isin(ref["client"].client_id).all()
    assert ref["compteur"].contrat_id.isin(ref["contrat"].contrat_id).all()
    assert ref["client"].type_client.value_counts().to_dict() == {
        "residentiel": 32,
        "commercial": 6,
        "industriel": 2,
    }
    assert list(ref["intervention"].columns) == [
        "intervention_id",
        "compteur_id",
        "type_intervention",
        "date_ouverture",
        "date_cloture",
        "statut",
    ]


def test_columns_expected_by_the_gold_layer(ref):
    assert set(ref["poste"].columns) == {
        "poste_id",
        "poste_nom",
        "secteur",
        "capacite_kva",
        "latitude",
        "longitude",
        "date_mise_service",
    }
    assert ref["poste"].latitude.between(33.4, 33.7).all()
    assert ref["poste"].longitude.between(-7.8, -7.4).all()
    assert set(ref["compteur"].columns) == {
        "compteur_id",
        "contrat_id",
        "poste_id",
        "date_mise_service",
        "date_resiliation",
    }
    assert set(ref["client"].type_client) == {"residentiel", "commercial", "industriel"}
    assert set(ref["contrat"].statut) == {"actif"}


def day_power(profile, day):
    """Puissance moyenne par heure locale d'un compteur de base 1 kW."""
    slots = pd.date_range(
        day, periods=96, freq="15min", tz="Africa/Casablanca"
    ).tz_convert("UTC")
    power = expected_power(np.array([profile]), np.array([1.0]), slots)[:, 0]
    return pd.Series(power, index=slots.tz_convert("Africa/Casablanca")), power.mean()


@pytest.mark.parametrize(
    "profile,first,last",
    [("residentiel", 19, 23), ("commercial", 9, 18), ("industriel", 9, 18)],
)
def test_profiles_peak_at_the_right_local_hours(profile, first, last):
    july, july_mean = day_power(profile, "2026-07-15")
    _, april_mean = day_power(profile, "2026-04-15")
    assert first <= july.idxmax().hour <= last
    assert july_mean > april_mean
