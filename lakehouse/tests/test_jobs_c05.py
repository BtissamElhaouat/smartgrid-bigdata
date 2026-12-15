"""Arguments communs des jobs appelés par Airflow (C-05) : --date-debut et --date-fin."""

import pytest

pytest.importorskip("pyspark")

from lakehouse.bronze import ingerer, verifier
from lakehouse.silver import construire
from quality import executer

ARGUMENTS = ["--date-debut", "2026-11-30 00:00:00", "--date-fin", "2026-12-01 00:00:00"]


@pytest.mark.parametrize("module", [ingerer, verifier, construire, executer])
def test_les_jobs_acceptent_les_arguments_communs(module, monkeypatch):
    lus = []

    class Fausse:
        class builder:
            @staticmethod
            def appName(_):
                lus.append("session")
                raise RuntimeError("stop")

    monkeypatch.setattr(module.SparkSession, "builder", Fausse.builder)
    # Les arguments sont reconnus : on arrive jusqu'à la session (erreur technique, code 1),
    # et non à l'erreur d'usage d'argparse (code 2, SystemExit).
    assert module.main(ARGUMENTS) == 1
    assert lus == ["session"]
