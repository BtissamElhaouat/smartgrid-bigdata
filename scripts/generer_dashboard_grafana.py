"""Génère le tableau de bord Grafana « Supervision de la chaîne de données ».

    python scripts/generer_dashboard_grafana.py

Écrit `monitoring/grafana/provisioning/dashboards/supervision.json`, chargé tel quel par Grafana
(provisioning). On garde ce script plutôt que d'éditer le JSON à la main : le fichier reste cohérent
et se relit en quelques lignes.
"""

from __future__ import annotations

import json
from pathlib import Path

SORTIE = (
    Path(__file__).resolve().parents[1]
    / "monitoring"
    / "grafana"
    / "provisioning"
    / "dashboards"
    / "supervision.json"
)
DS = {"type": "prometheus", "uid": "prometheus"}
_id = 0


def _prochain() -> int:
    global _id
    _id += 1
    return _id


def _cible(
    expr: str, legende: str = "", instant: bool = False, tableau: bool = False
) -> dict:
    cible = {"datasource": DS, "expr": expr, "legendFormat": legende, "refId": "A"}
    if instant:
        cible["instant"] = True
    if tableau:
        cible["format"] = "table"
    return cible


def _seuils(*etapes: tuple[str, float | None]) -> dict:
    return {
        "mode": "absolute",
        "steps": [{"color": couleur, "value": valeur} for couleur, valeur in etapes],
    }


def stat(
    titre, expr, x, y, w=4, unite="none", seuils=None, mappings=None, description=""
):
    champ = {
        "unit": unite,
        "thresholds": seuils or _seuils(("green", None)),
        "mappings": mappings or [],
    }
    return {
        "id": _prochain(),
        "type": "stat",
        "title": titre,
        "description": description,
        "datasource": DS,
        "gridPos": {"x": x, "y": y, "w": w, "h": 4},
        "targets": [_cible(expr, instant=True)],
        "fieldConfig": {"defaults": champ, "overrides": []},
        "options": {
            "reduceOptions": {"calcs": ["lastNotNull"], "values": False},
            "colorMode": "background",
            "graphMode": "none",
            "textMode": "auto",
        },
    }


def serie(titre, cibles, x, y, w=12, h=8, unite="none"):
    return {
        "id": _prochain(),
        "type": "timeseries",
        "title": titre,
        "datasource": DS,
        "gridPos": {"x": x, "y": y, "w": w, "h": h},
        "targets": [
            {**_cible(expr, legende), "refId": chr(65 + i)}
            for i, (expr, legende) in enumerate(cibles)
        ],
        "fieldConfig": {"defaults": {"unit": unite}, "overrides": []},
        "options": {"legend": {"displayMode": "list", "placement": "bottom"}},
    }


def jauges(titre, expr, legende, x, y, w=12, h=8, unite="none"):
    return {
        "id": _prochain(),
        "type": "bargauge",
        "title": titre,
        "datasource": DS,
        "gridPos": {"x": x, "y": y, "w": w, "h": h},
        "targets": [_cible(expr, legende, instant=True)],
        "fieldConfig": {"defaults": {"unit": unite, "min": 0}, "overrides": []},
        "options": {
            "orientation": "horizontal",
            "reduceOptions": {"calcs": ["lastNotNull"], "values": False},
            "displayMode": "gradient",
        },
    }


def tableau(titre, expr, x, y, w=12, h=8, unite="none"):
    return {
        "id": _prochain(),
        "type": "table",
        "title": titre,
        "datasource": DS,
        "gridPos": {"x": x, "y": y, "w": w, "h": h},
        "targets": [_cible(expr, instant=True, tableau=True)],
        "fieldConfig": {"defaults": {"unit": unite}, "overrides": []},
        "options": {"showHeader": True},
        "transformations": [
            {
                "id": "organize",
                "options": {
                    "excludeByName": {"Time": True, "job": True, "instance": True}
                },
            }
        ],
    }


def ligne(titre, y):
    return {
        "id": _prochain(),
        "type": "row",
        "title": titre,
        "collapsed": False,
        "gridPos": {"x": 0, "y": y, "w": 24, "h": 1},
        "panels": [],
    }


OK_ECHEC = [
    {
        "type": "value",
        "options": {
            "1": {"text": "OK", "color": "green"},
            "0": {"text": "ECHEC", "color": "red"},
        },
    }
]
VERT_ORANGE_ROUGE_PCT = _seuils(("green", None), ("orange", 0.02), ("red", 0.05))


def panneaux() -> list[dict]:
    p: list[dict] = []
    p.append(ligne("Chaîne de données (jobs de A)", 0))
    p += [
        stat(
            "Écart Bronze / Kafka",
            "sum(smartgrid_bronze_ecart)",
            0,
            1,
            seuils=_seuils(("green", None), ("red", 1)),
            description="Messages Kafka absents de Bronze, ou lignes en double. Doit rester à 0.",
        ),
        stat(
            "Dernier lot Bronze",
            "time() - smartgrid_bronze_dernier_lot_timestamp_seconds",
            4,
            1,
            unite="s",
            seuils=_seuils(("green", None), ("orange", 900), ("red", 1800)),
            description="Temps écoulé depuis le dernier lot ingéré (ingestion en continu).",
        ),
        stat(
            "Silver recalculé il y a",
            "time() - smartgrid_silver_derniere_execution_timestamp_seconds",
            8,
            1,
            unite="s",
            seuils=_seuils(("green", None), ("orange", 7200), ("red", 21600)),
        ),
        stat(
            "Taux de rejet (fenêtre)",
            "smartgrid_silver_fenetre_taux_rejet",
            12,
            1,
            unite="percentunit",
            seuils=VERT_ORANGE_ROUGE_PCT,
            description="Part des relevés de la dernière fenêtre mis en quarantaine.",
        ),
        stat(
            "Relevés imputés (fenêtre)",
            "smartgrid_silver_fenetre_imputes",
            16,
            1,
            description="Trous courts comblés par interpolation (est_impute).",
        ),
        stat(
            "Contrôles qualité en échec",
            "count(smartgrid_silver_controle_succes == 0) or vector(0)",
            20,
            1,
            seuils=_seuils(("green", None), ("red", 1)),
            description="Suites Great Expectations en échec à la dernière exécution.",
        ),
    ]
    p += [
        jauges(
            "Relevés en quarantaine par motif (dernière fenêtre)",
            "sum by (motif) (smartgrid_silver_fenetre_rejets)",
            "{{motif}}",
            0,
            5,
        ),
        tableau(
            "Contrôles Great Expectations", "smartgrid_silver_controle_succes", 12, 5
        ),
        serie(
            "Lignes par table Bronze", [("smartgrid_bronze_lignes", "{{table}}")], 0, 13
        ),
        serie(
            "Lignes par table Silver",
            [("smartgrid_silver_lignes", "{{table}}")],
            12,
            13,
        ),
    ]
    p.append(ligne("Orchestration et modèle (métriques de B, contrat C-06)", 21))
    p += [
        stat(
            "Jobs en échec",
            "count(smartgrid_job_last_status == 0) or vector(0)",
            0,
            22,
            seuils=_seuils(("green", None), ("red", 1)),
        ),
        stat(
            "Alertes actives",
            'count(ALERTS{alertstate="firing"}) or vector(0)',
            4,
            22,
            seuils=_seuils(("green", None), ("red", 1)),
        ),
        stat(
            "MAE du modèle (production)",
            'max(smartgrid_model_mae_kw{jeu="production"})',
            8,
            22,
            unite="kwatt",
        ),
        stat(
            "Postes prévus en surcharge (24 h)",
            "max(smartgrid_overload_predicted_postes)",
            12,
            22,
            seuils=_seuils(("green", None), ("orange", 1)),
        ),
        stat(
            "Prédictions : dernier scoring",
            "time() - smartgrid_predictions_last_scoring_timestamp_seconds",
            16,
            22,
            unite="s",
            seuils=_seuils(("green", None), ("orange", 3600), ("red", 7200)),
        ),
    ]
    p += [
        tableau(
            "Dernière exécution des tâches (1 = succès)",
            "smartgrid_job_last_status",
            0,
            26,
        ),
        tableau(
            "Fraîcheur des tables",
            "time() - smartgrid_table_max_event_timestamp_seconds",
            12,
            26,
            unite="s",
        ),
    ]
    p.append(ligne("Airflow (StatsD)", 34))
    p += [
        serie(
            "Battement du planificateur",
            [("rate(airflow_scheduler_heartbeat[5m])", "battements/s")],
            0,
            35,
        ),
        serie(
            "Tâches en cours et emplacements utilisés",
            [
                ("airflow_executor_running_tasks", "tâches en cours"),
                ("airflow_pool_running_slots", "emplacements utilisés"),
            ],
            12,
            35,
        ),
    ]
    return p


def dashboard() -> dict:
    return {
        "uid": "smartgrid-supervision",
        "title": "Supervision de la chaîne de données",
        "tags": ["smartgrid"],
        "timezone": "browser",
        "schemaVersion": 39,
        "version": 1,
        "refresh": "30s",
        "time": {"from": "now-6h", "to": "now"},
        "panels": panneaux(),
        "templating": {"list": []},
        "annotations": {"list": []},
        "description": "Jobs de A (Bronze, Silver, qualité), DAG de B (C-06) et Airflow.",
    }


def main() -> int:
    SORTIE.parent.mkdir(parents=True, exist_ok=True)
    SORTIE.write_text(
        json.dumps(dashboard(), indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )
    print(f"écrit : {SORTIE}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
