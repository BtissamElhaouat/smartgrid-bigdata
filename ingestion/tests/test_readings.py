from dataclasses import replace
from datetime import date, timedelta

import numpy as np
import pandas as pd
import pytest

from ingestion.generator.anomalies import inject
from ingestion.generator.readings import generate_day, initial_index
from ingestion.generator.reference import build_reference

DAY = date(2026, 3, 4)
COLUMNS = [
    "compteur_id",
    "mesure_ts",
    "emission_ts",
    "index_kwh",
    "puissance_kw",
    "tension_v",
]
STEP = pd.Timedelta(minutes=15)


@pytest.fixture
def day(cfg, attrs):
    return generate_day(cfg, attrs, DAY, initial_index(cfg, attrs))


def test_day_is_complete_and_reproducible(cfg, attrs, day):
    df, _ = day
    again, _ = generate_day(cfg, attrs, DAY, initial_index(cfg, attrs))
    pd.testing.assert_frame_equal(df, again)
    assert list(df.columns) == COLUMNS
    assert len(df) == 40 * 96
    assert df.mesure_ts.min() == pd.Timestamp("2026-03-04 00:00", tz="UTC")
    assert df.mesure_ts.max() == pd.Timestamp("2026-03-04 23:45", tz="UTC")
    assert df.tension_v.between(200, 240).all()
    delay = (df.emission_ts - df.mesure_ts - STEP).dt.total_seconds()
    assert delay.between(1, 30).all()


def test_index_follows_power(cfg, attrs, day):
    df, end = day
    first = df.groupby("compteur_id").head(1).set_index("compteur_id")
    start = pd.Series(initial_index(cfg, attrs), index=attrs.compteur_id)
    np.testing.assert_allclose(
        first.index_kwh, start[first.index] + first.puissance_kw * 0.25, atol=0.002
    )
    for _, meter in df.groupby("compteur_id"):
        np.testing.assert_allclose(
            meter.index_kwh.diff().iloc[1:],
            meter.puissance_kw.iloc[1:] * 0.25,
            atol=0.002,
        )
    np.testing.assert_allclose(
        end, df.groupby("compteur_id").tail(1).index_kwh, atol=0.002
    )


def test_next_day_continues_the_index(cfg, attrs, day):
    _, end = day
    following, _ = generate_day(cfg, attrs, DAY + timedelta(days=1), end)
    head = following.groupby("compteur_id").head(1)
    np.testing.assert_allclose(
        head.index_kwh - head.puissance_kw * 0.25, end, atol=0.002
    )


def test_anomaly_counts_match_rates_and_truth(cfg, attrs, day):
    clean, _ = day
    emitted, truth = inject(clean, cfg, DAY)
    expected = {name: round(rate * len(clean)) for name, rate in cfg.taux.items()}
    assert truth.type_anomalie.value_counts().to_dict() == expected
    assert list(truth.columns) == ["compteur_id", "mesure_ts", "type_anomalie"]
    assert len(emitted) == len(clean) - expected["manquant"] + expected["doublon"]

    key = ["compteur_id", "mesure_ts"]
    keys = pd.MultiIndex.from_frame(emitted[key])
    of = lambda kind: pd.MultiIndex.from_frame(truth[truth.type_anomalie == kind][key])
    assert not keys.isin(of("manquant")).any()
    assert keys.isin(of("doublon")).sum() == 2 * expected["doublon"]

    delay = emitted.emission_ts - emitted.mesure_ts - STEP
    late = keys.isin(of("retard"))
    assert delay[late].between(pd.Timedelta(hours=1), pd.Timedelta(hours=48)).all()
    assert (delay[~late] <= pd.Timedelta(seconds=30)).all()

    original = clean.set_index(key).index_kwh
    bad = emitted[keys.isin(of("index_incoherent"))].set_index(key)
    previous = original.groupby(level=0).shift(1)
    assert all(
        row.index_kwh < 0 or row.index_kwh < previous.fillna(original)[name]
        for name, row in bad.iterrows()
    )
    assert (bad.index_kwh != original[bad.index]).all()

    spikes = emitted[keys.isin(of("pic"))].set_index(key)
    factor = spikes.puissance_kw / clean.set_index(key).puissance_kw[spikes.index]
    assert factor.between(2.9, 6.1).all()


def test_overload_is_observable_over_the_configured_period(cfg, attrs):
    cfg = replace(cfg, debut=date(2026, 10, 5), fin=date(2026, 11, 30))
    ref = build_reference(cfg)
    index = initial_index(cfg, attrs)
    days = []
    for offset in range((cfg.fin - cfg.debut).days + 1):
        df, index = generate_day(cfg, attrs, cfg.debut + timedelta(days=offset), index)
        days.append(df)
    readings = pd.concat(days).merge(
        attrs[["compteur_id", "poste_id"]], on="compteur_id"
    )
    load = readings.groupby(["poste_id", "mesure_ts"]).puissance_kw.sum()
    limit = ref["poste"].set_index("poste_id").capacite_kva * 0.9
    ratio = load / limit.reindex(load.index.get_level_values(0)).to_numpy()
    peak = ratio.groupby(level=0).max()
    assert 1 <= (peak >= 1).sum() < len(peak)
    assert (peak < 0.9).any()
