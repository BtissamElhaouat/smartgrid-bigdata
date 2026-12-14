import json
from dataclasses import replace
from datetime import date

import pytest

from ingestion.generator.direct import publier
from ingestion.generator.generate_data import main
from ingestion.generator.historique import run_history
from ingestion.generator.sinks import KafkaSink

EVENT = {
    "compteur_id": "MTR-000001",
    "mesure_ts": "2026-01-15T00:15:00.000Z",
    "emission_ts": "2026-01-15T00:30:09.000Z",
    "index_kwh": 1.5,
    "puissance_kw": 0.5,
    "tension_v": 220.0,
}


class FakeProducer:
    def __init__(self, error=None, remaining=0, full_once=False):
        self.sent, self.error, self.remaining, self.full_once = (
            [],
            error,
            remaining,
            full_once,
        )

    def produce(self, topic, key=None, value=None, on_delivery=None):
        if self.full_once:
            self.full_once = False
            raise BufferError("file pleine")
        self.sent.append((topic, key, value))
        self.callback = on_delivery

    def poll(self, timeout):
        return 0

    def flush(self, timeout):
        if self.sent:
            self.callback(self.error, None)
        return self.remaining


def test_message_is_keyed_by_meter_on_the_readings_topic():
    producer = FakeProducer(full_once=True)
    KafkaSink("unused:9092", producer=producer).send([EVENT])
    ((topic, key, value),) = producer.sent
    assert (topic, key) == ("releve", "MTR-000001")
    assert json.loads(value) == EVENT


@pytest.mark.parametrize(
    "producer", [FakeProducer(error="broker down"), FakeProducer(remaining=1)]
)
def test_undelivered_messages_raise(producer):
    with pytest.raises(RuntimeError, match="Kafka"):
        KafkaSink("unused:9092", producer=producer).send([EVENT])


def test_unreachable_broker_raises():
    with pytest.raises(RuntimeError, match="Kafka"):
        KafkaSink("localhost:1", timeout=3).send([EVENT])


class Recorder:
    def __init__(self):
        self.events = []

    def send(self, events):
        self.events.extend(events)


@pytest.fixture
def two_months(cfg):
    cfg = replace(
        cfg,
        debut=date(2026, 1, 30),
        fin=date(2026, 2, 2),
        taux={
            "manquant": 0.0,
            "doublon": 0.0,
            "retard": 0.1,
            "index_incoherent": 0.0,
            "pic": 0.0,
        },
    )
    run_history(cfg)
    return cfg


def test_publish_sends_the_period_in_emission_order(two_months):
    sink = Recorder()
    assert (
        publier(two_months, sink, date(2026, 1, 31), date(2026, 2, 1))
        == len(sink.events)
        == 2 * 3840
    )
    emitted = [event["emission_ts"] for event in sink.events]
    assert emitted == sorted(emitted)
    readings = [event["mesure_ts"] for event in sink.events]
    assert min(readings) == "2026-01-31T00:00:00.000Z"
    assert max(readings) == "2026-02-01T23:45:00.000Z"


def test_publish_without_data_is_an_error(two_months):
    with pytest.raises(RuntimeError, match="aucun relevé"):
        publier(two_months, Recorder(), date(2027, 1, 1), date(2027, 1, 2))


def test_cli_names_the_missing_kafka_variable(tmp_path, capsys, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("KAFKA_BOOTSTRAP_SERVERS", raising=False)
    assert (
        main(["publier", "--date-debut", "2026-01-01", "--date-fin", "2026-01-02"]) == 1
    )
    assert "KAFKA_BOOTSTRAP_SERVERS" in capsys.readouterr().err
