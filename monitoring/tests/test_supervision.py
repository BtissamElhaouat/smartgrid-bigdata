import json
import re
import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
TABLEAU = (
    ROOT / "monitoring" / "grafana" / "provisioning" / "dashboards" / "supervision.json"
)
ALERTES = ROOT / "monitoring" / "prometheus" / "alerts.yml"

# Métriques de B (contrat C-06, docs/decisions.md).
METRIQUES_B = {
    "smartgrid_job_last_status",
    "smartgrid_job_last_success_timestamp_seconds",
    "smartgrid_job_duration_seconds",
    "smartgrid_table_max_event_timestamp_seconds",
    "smartgrid_table_rows",
    "smartgrid_predictions_last_scoring_timestamp_seconds",
    "smartgrid_predictions_horizon_end_timestamp_seconds",
    "smartgrid_model_mae_kw",
    "smartgrid_model_rmse_kw",
    "smartgrid_model_overload_recall",
    "smartgrid_model_overload_precision",
    "smartgrid_model_info",
    "smartgrid_overload_predicted_postes",
}
# Métriques de A, publiées par `lakehouse/` (voir `lakehouse/metriques.py`).
METRIQUES_A = {
    "smartgrid_bronze_verification_timestamp_seconds",
    "smartgrid_bronze_lignes",
    "smartgrid_bronze_messages_kafka",
    "smartgrid_bronze_ecart",
    "smartgrid_bronze_dernier_lot_timestamp_seconds",
    "smartgrid_bronze_dernier_lot_lignes",
    "smartgrid_silver_derniere_execution_timestamp_seconds",
    "smartgrid_silver_fenetre_taux_rejet",
    "smartgrid_silver_fenetre_imputes",
    "smartgrid_silver_fenetre_rejets",
    "smartgrid_silver_lignes",
    "smartgrid_silver_controle_succes",
}
CONNUES = (
    METRIQUES_A
    | METRIQUES_B
    | {
        "ALERTS",
        "airflow_scheduler_heartbeat",
        "airflow_executor_running_tasks",
        "airflow_pool_running_slots",
    }
)


def _metriques_utilisees(expr: str) -> set[str]:
    sans_texte = re.sub(r'"[^"]*"', "", expr)
    return set(re.findall(r"\b((?:smartgrid|airflow)_\w+|ALERTS)\b", sans_texte))


def _tableau():
    return json.loads(TABLEAU.read_text(encoding="utf-8"))


def test_le_tableau_de_bord_correspond_au_generateur():
    """Le JSON versionné est exactement celui que produit `scripts/generer_dashboard_grafana.py`."""
    sys.path.insert(0, str(ROOT / "scripts"))
    try:
        import generer_dashboard_grafana as generateur
    finally:
        sys.path.pop(0)
    attendu = json.dumps(generateur.dashboard(), indent=2, ensure_ascii=False) + "\n"
    assert TABLEAU.read_text(encoding="utf-8").replace("\r\n", "\n") == attendu


def test_panneaux_sans_chevauchement_et_dans_la_grille():
    cases = set()
    for panneau in _tableau()["panels"]:
        g = panneau["gridPos"]
        assert 0 <= g["x"] and g["x"] + g["w"] <= 24, panneau["title"]
        for x in range(g["x"], g["x"] + g["w"]):
            for y in range(g["y"], g["y"] + g["h"]):
                assert (x, y) not in cases, f"chevauchement : {panneau['title']}"
                cases.add((x, y))


def test_le_tableau_n_utilise_que_des_metriques_connues():
    for panneau in _tableau()["panels"]:
        for cible in panneau.get("targets", []):
            inconnues = _metriques_utilisees(cible["expr"]) - CONNUES
            assert not inconnues, (panneau["title"], inconnues)
            assert panneau["datasource"]["uid"] == "prometheus"


def test_les_alertes_n_utilisent_que_des_metriques_connues():
    groupes = yaml.safe_load(ALERTES.read_text(encoding="utf-8"))["groups"]
    regles = [r for g in groupes for r in g["rules"]]
    assert len(regles) >= 9
    for regle in regles:
        assert not _metriques_utilisees(regle["expr"]) - CONNUES, regle["alert"]
        assert regle["labels"]["severity"] in {"critique", "avertissement"}


def test_seuils_de_c06_dans_les_alertes():
    texte = ALERTES.read_text(encoding="utf-8")
    assert "> 7200" in texte  # fraîcheur Gold et scoring : 2 h
    assert "20 * 3600" in texte  # fin d'horizon des prédictions
    assert "1.2 *" in texte  # modèle : +20 % par rapport à la validation


def test_prometheus_charge_les_alertes_et_le_compose_les_monte():
    prom = yaml.safe_load(
        (ROOT / "monitoring/prometheus/prometheus.yml").read_text(encoding="utf-8")
    )
    assert prom["rule_files"] == ["/etc/prometheus/alerts.yml"]
    compose = yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))[
        "services"
    ]
    assert any(
        "alerts.yml:/etc/prometheus/alerts.yml" in v
        for v in compose["prometheus"]["volumes"]
    )
    assert (
        compose["spark"]["environment"]["PUSHGATEWAY_URL"] == "http://pushgateway:9091"
    )
