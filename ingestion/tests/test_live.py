from dataclasses import replace
from datetime import date

import pandas as pd
import pytest

from ingestion.generator.direct import run_live
from ingestion.generator.generate_data import main
from ingestion.generator.historique import run_history
from ingestion.generator.sinks import JsonlSink

FIELDS = [
    "compteur_id",
    "mesure_ts",
    "emission_ts",
    "index_kwh",
    "puissance_kw",
    "tension_v",
]
RESUME = pd.Timestamp("2026-01-16 23:45", tz="UTC")
STEP = pd.Timedelta(minutes=15)


class Recorder:
    def __init__(self):
        self.batches = []

    def send(self, events):
        self.batches.append(list(events))

    def close(self):
        pass

    @property
    def events(self):
        return [event for batch in self.batches for event in batch]


@pytest.fixture
def short(cfg):
    cfg = replace(cfg, debut=date(2026, 1, 15), fin=date(2026, 1, 16))
    run_history(cfg)
    return cfg


def live(cfg, slots, sink=None):
    sink = sink or Recorder()
    run_live(cfg, sink, slots=slots, speed=900, sleep=lambda _: None)
    return sink


def test_without_history_says_to_run_it(cfg, capsys):
    with pytest.raises(RuntimeError, match="historique"):
        live(cfg, 1)


def test_cli_without_history_fails(tmp_path, capsys, monkeypatch):
    monkeypatch.chdir(tmp_path)
    assert main(["direct", "--slots", "1"]) == 1
    assert "historique" in capsys.readouterr().err


def test_events_follow_the_history(short):
    events = live(short, 4).events
    assert all(list(event) == FIELDS for event in events)
    assert events[0]["mesure_ts"] == "2026-01-17T00:00:00.000Z"
    assert max(e["mesure_ts"] for e in events) == "2026-01-17T00:45:00.000Z"

    history = pd.read_parquet(
        next((short.dossier_donnees / "historique").glob("*/releve.parquet"))
    )
    last = (
        history[(history.mesure_ts == RESUME) & (history.index_kwh > 0)]
        .drop_duplicates("compteur_id")
        .set_index("compteur_id")
        .index_kwh
    )
    first = {e["compteur_id"]: e for e in reversed(events)}
    checked = [
        m
        for m in last.index
        if m in first and first[m]["mesure_ts"] == "2026-01-17T00:00:00.000Z"
    ]
    assert len(checked) > 30
    close = [
        abs(first[m]["index_kwh"] - last[m] - first[m]["puissance_kw"] * 0.25) < 0.002
        for m in checked
    ]
    assert sum(close) >= len(close) - 1


def test_restart_continues_without_repeating(short):
    split = live(short, 100)
    live(short, 20, split)
    run_history(short)
    assert split.events == live(short, 120).events


def test_late_readings_wait_for_their_emission_time(cfg):
    cfg = replace(
        cfg,
        debut=date(2026, 1, 15),
        fin=date(2026, 1, 16),
        taux={
            "manquant": 0.0,
            "doublon": 0.0,
            "retard": 0.2,
            "index_incoherent": 0.0,
            "pic": 0.0,
        },
    )
    run_history(cfg)
    late = 0
    for number, batch in enumerate(live(cfg, 150).batches, start=1):
        now = RESUME + STEP * number
        for event in batch:
            delay = (
                pd.Timestamp(event["emission_ts"])
                - pd.Timestamp(event["mesure_ts"])
                - STEP
            )
            if delay >= pd.Timedelta(hours=1):
                late += 1
                assert pd.Timestamp(event["emission_ts"]) <= now + STEP + pd.Timedelta(
                    seconds=30
                )
            else:
                assert pd.Timestamp(event["mesure_ts"]) == now
    assert late > 0


def test_a_failed_send_does_not_advance(short):
    class Broken(Recorder):
        def send(self, events):
            raise RuntimeError("injoignable")

    with pytest.raises(RuntimeError):
        live(short, 2, Broken())
    assert live(short, 1).events[0]["mesure_ts"] == "2026-01-17T00:00:00.000Z"


def test_jsonl_sink_appends(short, tmp_path):
    path = tmp_path / "out" / "events.jsonl"
    for _ in range(2):
        sink = JsonlSink(path)
        live(short, 1, sink)
        sink.close()
    assert len(path.read_text(encoding="utf-8").splitlines()) >= 70


def test_live_anomalies_are_recorded_for_verification(short):
    events = live(short, 96).events
    truth = pd.read_json(
        short.dossier_donnees / "verite" / "anomalies_direct.jsonl",
        lines=True,
        dtype=False,
    )
    assert list(truth.columns) == ["compteur_id", "mesure_ts", "type_anomalie"]
    sent = pd.Series(
        [(e["compteur_id"], e["mesure_ts"]) for e in events]
    ).value_counts()
    keys = {
        kind: set(zip(group.compteur_id, group.mesure_ts))
        for kind, group in truth.groupby("type_anomalie")
    }
    assert set(keys) == {"manquant", "doublon", "retard", "index_incoherent", "pic"}
    assert set(sent[sent == 2].index) <= keys["doublon"]
    assert not keys["manquant"] & set(sent.index)
    assert len(truth) == round(0.008 * 3840) + 19 + 19 + 8 + 4


def test_history_clears_previous_live_output(short):
    sink = JsonlSink(short.dossier_donnees / "direct" / "events.jsonl")
    live(short, 2, sink)
    sink.close()
    run_history(short)
    assert not (short.dossier_donnees / "direct").exists()
    assert not (short.dossier_donnees / "verite" / "anomalies_direct.jsonl").exists()
