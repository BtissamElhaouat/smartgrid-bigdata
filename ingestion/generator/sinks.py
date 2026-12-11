"""Destinations des événements. Un envoi qui échoue doit lever une exception."""

import json
import sys
from pathlib import Path
from typing import Protocol

import pandas as pd

FIELDS = [
    "compteur_id",
    "mesure_ts",
    "emission_ts",
    "index_kwh",
    "puissance_kw",
    "tension_v",
]


class Sink(Protocol):
    def send(self, events: list[dict]) -> None: ...

    def close(self) -> None: ...


def iso(series: pd.Series) -> pd.Series:
    return series.dt.strftime("%Y-%m-%dT%H:%M:%S.%f").str[:-3] + "Z"


def to_events(df: pd.DataFrame) -> list[dict]:
    out = df[FIELDS].copy()
    for column in ("mesure_ts", "emission_ts"):
        out[column] = iso(out[column])
    return out.to_dict("records")


class StdoutSink:
    def send(self, events):
        sys.stdout.writelines(json.dumps(event) + "\n" for event in events)
        sys.stdout.flush()

    def close(self):
        pass


class JsonlSink:
    def __init__(self, path: Path):
        path.parent.mkdir(parents=True, exist_ok=True)
        self._file = path.open("a", encoding="utf-8")

    def send(self, events):
        self._file.writelines(json.dumps(event) + "\n" for event in events)
        self._file.flush()

    def close(self):
        self._file.close()


class KafkaSink:
    """Envoi confirmé : send() ne rend la main que lorsque Kafka a tout accepté."""

    def __init__(
        self, bootstrap: str, topic: str = "releve", producer=None, timeout: float = 30
    ):
        if producer is None:
            from confluent_kafka import Producer

            producer = Producer(
                {
                    "bootstrap.servers": bootstrap,
                    "enable.idempotence": True,
                    "message.timeout.ms": int(timeout * 800),
                }
            )
        self._producer, self._topic, self._timeout = producer, topic, timeout

    def send(self, events):
        errors = []

        def report(error, _message):
            if error is not None:
                errors.append(error)

        for event in events:
            while True:
                try:
                    self._producer.produce(
                        self._topic,
                        key=event["compteur_id"],
                        value=json.dumps(event),
                        on_delivery=report,
                    )
                    break
                except BufferError:
                    self._producer.poll(1)
            self._producer.poll(0)
        remaining = self._producer.flush(self._timeout)
        if errors or remaining:
            detail = errors[0] if errors else "délai dépassé"
            raise RuntimeError(
                f"envoi Kafka échoué ({len(errors) + remaining} messages) : {detail}"
            )

    def close(self):
        pass
