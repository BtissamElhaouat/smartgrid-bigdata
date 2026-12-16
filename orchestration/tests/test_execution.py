import logging
import sys
from datetime import UTC, datetime

import pytest
from smartgrid import taches
from smartgrid.execution import EchecControle, EchecTechnique, executer


def _python(code: str) -> list[str]:
    return [sys.executable, "-c", code]


def test_code_0_succes_et_sortie_recopiee(caplog):
    with caplog.at_level(logging.INFO, logger="smartgrid.execution"):
        executer(_python("print('bonjour Gold')"))
    assert "bonjour Gold" in caplog.text


def test_code_2_controle_sans_nouvelle_tentative():
    with pytest.raises(EchecControle) as exc:
        executer(_python("import sys; sys.exit(2)"))
    # En Airflow, EchecControle hérite d'AirflowFailException : pas de retry.
    assert "code 2" in str(exc.value)


@pytest.mark.parametrize("code", [1, 3, 137])
def test_autres_codes_erreur_technique(code):
    with pytest.raises(EchecTechnique, match=f"code {code}"):
        executer(_python(f"import sys; sys.exit({code})"))


def test_echec_controle_n_est_pas_un_echec_technique():
    assert not issubclass(EchecControle, EchecTechnique)


def test_lancer_job_de_a_sans_commande_echoue(monkeypatch):
    monkeypatch.delenv("SMARTGRID_CMD_SILVER", raising=False)
    with pytest.raises(RuntimeError, match="SMARTGRID_CMD_SILVER"):
        taches.lancer_job(
            "silver", data_interval_end=datetime(2026, 12, 11, 5, tzinfo=UTC)
        )


def test_fenetre_par_defaut_de_49_heures(monkeypatch):
    vus = []
    monkeypatch.setattr(taches, "executer", lambda argv, cwd=None: vus.append(argv))
    taches.lancer_job("gold", data_interval_end=datetime(2026, 12, 11, 5, tzinfo=UTC))
    argv = vus[0]
    assert argv[argv.index("--date-debut") + 1] == "2026-12-09 04:00:00"


def test_lancer_job_passe_la_fenetre_du_run(monkeypatch):
    vus = []
    monkeypatch.setattr(taches, "executer", lambda argv, cwd=None: vus.append(argv))
    taches.lancer_job(
        "gold",
        data_interval_end=datetime(2026, 12, 11, 5, tzinfo=UTC),
        params={"fenetre_h": 720},
    )
    argv = vus[0]
    assert argv[argv.index("--date-debut") + 1] == "2026-11-11 05:00:00"
    assert argv[argv.index("--date-fin") + 1] == "2026-12-11 05:00:00"


def test_run_manuel_sans_intervalle_prend_l_heure_courante(monkeypatch):
    vus = []
    monkeypatch.setattr(taches, "executer", lambda argv, cwd=None: vus.append(argv))
    taches.lancer_job("scoring")
    ts = vus[0][vus[0].index("--scoring-ts") + 1]
    assert ts.endswith(":00:00")
