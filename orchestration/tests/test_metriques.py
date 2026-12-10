import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from types import SimpleNamespace

import pytest
from smartgrid.metriques import (
    Metrique,
    format_exposition,
    metriques_tache,
    pousser,
    rappel_echec,
    rappel_succes,
    url_groupe,
)


def test_format_exposition_prometheus():
    texte = format_exposition(
        [
            Metrique(
                "smartgrid_table_rows", 42, {"layer": "gold", "table": "t"}, "Lignes"
            ),
            Metrique("smartgrid_table_rows", 7, {"table": "u", "layer": "ml"}),
            Metrique("smartgrid_overload_predicted_postes", 2, {"horizon": "24h"}),
        ]
    )
    assert texte == (
        "# HELP smartgrid_table_rows Lignes\n"
        "# TYPE smartgrid_table_rows gauge\n"
        'smartgrid_table_rows{layer="gold",table="t"} 42.0\n'
        'smartgrid_table_rows{layer="ml",table="u"} 7.0\n'
        "# HELP smartgrid_overload_predicted_postes smartgrid_overload_predicted_postes\n"
        "# TYPE smartgrid_overload_predicted_postes gauge\n"
        'smartgrid_overload_predicted_postes{horizon="24h"} 2.0\n'
    )


def test_valeurs_speciales_et_echappement():
    texte = format_exposition(
        [Metrique("smartgrid_x", float("nan"), {"run_id": 'a"b'})]
    )
    assert 'smartgrid_x{run_id="a\\"b"} NaN' in texte


@pytest.mark.parametrize("label", ["poste_id", "client_id", "compteur_id"])
def test_labels_a_forte_cardinalite_interdits(label):
    with pytest.raises(ValueError, match="interdits"):
        Metrique("smartgrid_x", 1, {label: "P001"})


def test_prefixe_obligatoire():
    with pytest.raises(ValueError):
        Metrique("charge", 1)


def test_url_de_groupe_encodee():
    assert url_groupe(
        "http://pg:9091/", "airflow", {"dag_id": "a b", "task_id": "gold"}
    ) == ("http://pg:9091/metrics/job/airflow/dag_id/a%20b/task_id/gold")


def test_echec_ne_change_pas_le_dernier_succes():
    noms = {m.nom for m in metriques_tache("d", "t", False, 12.0, 1e9)}
    assert noms == {"smartgrid_job_last_status", "smartgrid_job_duration_seconds"}
    noms = {m.nom for m in metriques_tache("d", "t", True, None, 1e9)}
    assert "smartgrid_job_last_success_timestamp_seconds" in noms


def test_sans_url_rien_n_est_envoye(monkeypatch):
    monkeypatch.delenv("SMARTGRID_PUSHGATEWAY_URL", raising=False)
    assert pousser([Metrique("smartgrid_x", 1)], job="j") is False


def test_pushgateway_injoignable_ne_leve_pas():
    assert (
        pousser(
            [Metrique("smartgrid_x", 1)], job="j", url="http://127.0.0.1:9", delai_s=1
        )
        is False
    )


@pytest.fixture
def faux_pushgateway():
    recus = []

    class Gestionnaire(BaseHTTPRequestHandler):
        def do_POST(self):
            corps = self.rfile.read(int(self.headers["Content-Length"])).decode()
            recus.append((self.command, self.path, corps))
            self.send_response(200)
            self.end_headers()

        def log_message(self, *args):
            pass

    serveur = HTTPServer(("127.0.0.1", 0), Gestionnaire)
    threading.Thread(target=serveur.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{serveur.server_port}", recus
    serveur.shutdown()


def test_envoi_au_pushgateway(faux_pushgateway):
    url, recus = faux_pushgateway
    assert pousser([Metrique("smartgrid_x", 3)], job="j", groupe={"a": "b"}, url=url)
    methode, chemin, corps = recus[0]
    assert (methode, chemin) == ("POST", "/metrics/job/j/a/b")
    assert "smartgrid_x 3.0" in corps


def test_rappels_airflow(faux_pushgateway, monkeypatch):
    url, recus = faux_pushgateway
    monkeypatch.setenv("SMARTGRID_PUSHGATEWAY_URL", url)
    ti = SimpleNamespace(
        dag_id="smartgrid_bout_en_bout", task_id="gold", duration=4.5, start_date=None
    )
    rappel_succes({"ti": ti})
    rappel_echec({"ti": ti})
    assert [r[1] for r in recus] == [
        "/metrics/job/airflow/dag_id/smartgrid_bout_en_bout/task_id/gold"
    ] * 2
    assert (
        'smartgrid_job_last_status{dag_id="smartgrid_bout_en_bout",task_id="gold"} 1.0'
        in recus[0][2]
    )
    assert 'task_id="gold"} 0.0' in recus[1][2]


def test_un_rappel_ne_fait_jamais_echouer_la_tache():
    rappel_succes({})  # contexte inutilisable : l'erreur est seulement journalisée
