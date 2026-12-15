import http.server
import threading

import pytest

from lakehouse import metriques


def test_format_d_exposition_prometheus():
    texte = metriques.formater(
        [
            ("smartgrid_silver_lignes", 12, {"table": "silver_releve"}),
            ("smartgrid_silver_lignes", 3, {"table": "silver_poste"}),
            ("smartgrid_silver_fenetre_taux_rejet", 0.008, {}),
        ]
    )
    assert texte == (
        "# TYPE smartgrid_silver_lignes gauge\n"
        'smartgrid_silver_lignes{table="silver_releve"} 12.0\n'
        'smartgrid_silver_lignes{table="silver_poste"} 3.0\n'
        "# TYPE smartgrid_silver_fenetre_taux_rejet gauge\n"
        "smartgrid_silver_fenetre_taux_rejet 0.008\n"
    )


def test_label_echappe_et_nom_invalide_refuse():
    assert r'motif="a\"b"' in metriques.formater([("smartgrid_x", 1, {"motif": 'a"b'})])
    with pytest.raises(ValueError, match="invalide"):
        metriques.formater([("Smartgrid-X", 1, {})])


def test_sans_adresse_ou_sans_serveur_ne_fait_pas_echouer_le_job(monkeypatch, capsys):
    monkeypatch.delenv("PUSHGATEWAY_URL", raising=False)
    assert metriques.pousser("essai", [("smartgrid_x", 1, {})]) is False
    # Port fermé : avertissement sur la sortie d'erreur, aucune exception.
    assert (
        metriques.pousser("essai", [("smartgrid_x", 1, {})], url="http://127.0.0.1:9")
        is False
    )
    assert "avertissement" in capsys.readouterr().err


def test_pousser_envoie_un_put_au_groupe_du_job():
    recu = {}

    class Gestionnaire(http.server.BaseHTTPRequestHandler):
        def do_PUT(self):
            recu["chemin"] = self.path
            recu["corps"] = self.rfile.read(
                int(self.headers["Content-Length"])
            ).decode()
            self.send_response(200)
            self.end_headers()

        def log_message(self, *_):
            pass

    serveur = http.server.HTTPServer(("127.0.0.1", 0), Gestionnaire)
    fil = threading.Thread(target=serveur.serve_forever, daemon=True)
    fil.start()
    try:
        url = f"http://127.0.0.1:{serveur.server_port}"
        assert (
            metriques.pousser("silver", [("smartgrid_silver_x", 2, {})], url=url)
            is True
        )
    finally:
        serveur.shutdown()
    assert recu["chemin"] == "/metrics/job/silver"
    assert "smartgrid_silver_x 2.0" in recu["corps"]
