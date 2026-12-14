"""Mode direct : reprend après l'historique, un quart d'heure à la fois."""

import itertools
import json
import time
from datetime import date, timedelta

import pandas as pd

from .anomalies import inject
from .config import Config
from .historique import save_state
from .readings import STEP, generate_day
from .reference import build_reference, meter_attributes
from .sinks import Sink, iso, to_events

LATE_AFTER = pd.Timedelta(hours=1) + STEP
CHUNK = 10_000


def _load_state(cfg: Config) -> dict:
    path = cfg.dossier_donnees / "etat.json"
    if not path.exists():
        raise RuntimeError("aucun historique : lancez d'abord la commande history")
    return json.loads(path.read_text(encoding="utf-8"))


def _record_truth(cfg: Config, rows: pd.DataFrame) -> None:
    """Garde la trace des anomalies du direct, pour vérifier Silver."""
    if rows.empty:
        return
    path = cfg.dossier_donnees / "verite" / "anomalies_direct.jsonl"
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as file:
        rows.assign(mesure_ts=iso(rows.mesure_ts)).to_json(
            file, orient="records", lines=True
        )


def run_live(
    cfg: Config, sink: Sink, slots: int | None, speed: float, sleep=time.sleep
) -> int:
    """Envoie `slots` quarts d'heure (sans fin si None) et renvoie le nombre d'événements."""
    if speed <= 0:
        raise ValueError("speed doit être positif")
    state = _load_state(cfg)
    attrs = meter_attributes(cfg, build_reference(cfg))
    day, index = date.fromisoformat(state["day"]), state["index_start"]
    slot = pd.Timestamp(state["last_slot"])
    pending = state.get("pending", [])
    emitted, truth, loaded, sent = None, None, None, 0

    for number in itertools.count() if slots is None else range(slots):
        if number:
            sleep(900 / speed)
        slot += STEP
        if loaded != day:
            clean, day_end = generate_day(cfg, attrs, day, index)
            emitted, truth = inject(clean, cfg, day)
            loaded = day

        rows = emitted[emitted.mesure_ts == slot]
        late = rows.emission_ts - rows.mesure_ts >= LATE_AFTER
        waiting = pending + to_events(rows[late])
        # un pas est publié à sa fin ; un envoi normal suit de 30 s au plus
        now = f"{slot + STEP + pd.Timedelta(seconds=30):%Y-%m-%dT%H:%M:%S}.000Z"
        batch = to_events(rows[~late]) + [
            event for event in waiting if event["emission_ts"] <= now
        ]

        sink.send(batch)
        sent += len(batch)
        _record_truth(cfg, truth[truth.mesure_ts == slot])
        pending = [event for event in waiting if event["emission_ts"] > now]
        if slot == pd.Timestamp(day, tz="UTC") + pd.Timedelta(days=1) - STEP:
            day, index = day + timedelta(days=1), day_end
        save_state(cfg, day, index, slot, pending)
    return sent


def publier(cfg: Config, sink: Sink, start: date, end: date) -> int:
    """Envoie l'historique des jours start..end, dans l'ordre d'envoi, mois par mois."""
    first = pd.Timestamp(start, tz="UTC")
    last = pd.Timestamp(end, tz="UTC") + pd.Timedelta(days=1)
    carried, sent = None, 0

    def send(frame):
        nonlocal sent
        events = to_events(frame)
        for offset in range(0, len(events), CHUNK):
            sink.send(events[offset : offset + CHUNK])
        sent += len(events)

    for folder in sorted((cfg.dossier_donnees / "historique").glob("mois=*")):
        month = pd.Timestamp(folder.name.removeprefix("mois=") + "-01", tz="UTC")
        following = month + pd.offsets.MonthBegin(1)
        if following <= first or month >= last:
            continue
        frame = pd.read_parquet(folder / "releve.parquet")
        frame = frame[(frame.mesure_ts >= first) & (frame.mesure_ts < last)]
        if carried is not None:
            frame = pd.concat([carried, frame])
        frame = frame.sort_values(["emission_ts", "compteur_id"], kind="stable")
        # les retards qui débordent sur le mois suivant attendent leur tour
        send(frame[frame.emission_ts < following])
        carried = frame[frame.emission_ts >= following]
    if carried is not None:
        send(carried)
    if not sent:
        raise RuntimeError(
            f"aucun relevé entre {start} et {end} : lancez history sur cette période"
        )
    return sent
