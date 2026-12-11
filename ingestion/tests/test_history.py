import json
from dataclasses import replace
from datetime import date
from pathlib import Path

import pandas as pd
import pytest
import yaml

from ingestion.generator.generate_data import main
from ingestion.generator.historique import run_history

DAYS = 40


@pytest.fixture
def short(cfg):
    return replace(cfg, debut=date(2026, 1, 15), fin=date(2026, 2, 23))


def test_history_writes_months_truth_and_state(short):
    written = run_history(short)
    data = short.dossier_donnees
    assert sorted(p.name for p in (data / "historique").iterdir()) == [
        "mois=2026-01",
        "mois=2026-02",
    ]
    rows = sum(
        len(pd.read_parquet(p)) for p in (data / "historique").glob("*/releve.parquet")
    )
    assert rows == written == DAYS * (3840 - 31 + 19)
    assert len(pd.read_parquet(data / "verite" / "anomalies.parquet")) == DAYS * (
        31 + 19 + 19 + 8 + 4
    )
    state = json.loads((data / "etat.json").read_text())
    assert state["day"] == "2026-02-24"
    assert state["last_slot"] == "2026-02-23T23:45:00+00:00"
    assert len(state["index_start"]) == 40


def test_rerunning_replaces_instead_of_duplicating(short):
    first = run_history(short)
    assert run_history(short) == first
    assert len(list((short.dossier_donnees / "historique").glob("*/*.parquet"))) == 2


def test_reference_command_writes_five_csv(tmp_path):
    config = yaml.safe_load(
        Path("ingestion/generator/config.yaml").read_text(encoding="utf-8")
    )
    config.update(postes=4, compteurs=40, dossier_donnees=str(tmp_path / "data"))
    path = tmp_path / "config.yaml"
    path.write_text(yaml.safe_dump(config), encoding="utf-8")

    assert main(["--config", str(path), "reference"]) == 0
    assert sorted(p.stem for p in (tmp_path / "data" / "reference").glob("*.csv")) == [
        "client",
        "compteur",
        "contrat",
        "intervention",
        "poste",
    ]


def test_invalid_config_gives_a_message_and_failure_code(tmp_path, capsys):
    path = tmp_path / "config.yaml"
    path.write_text(
        Path("ingestion/generator/config.yaml")
        .read_text(encoding="utf-8")
        .replace("compteurs: 400", "compteurs: 3"),
        encoding="utf-8",
    )
    assert main(["--config", str(path), "historique"]) == 1
    assert "compteur" in capsys.readouterr().err


def test_wrong_arguments_are_a_technical_error_not_a_quality_failure():
    with pytest.raises(SystemExit) as exit_info:
        main(["inconnue"])
    assert exit_info.value.code == 1
