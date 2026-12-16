import re
from pathlib import Path

import pytest
import yaml

from infra.preparer_env import preparer

ROOT = Path(__file__).resolve().parents[2]
TEXT = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
SERVICES = yaml.safe_load(TEXT)["services"]
EXAMPLE = (ROOT / ".env.example").read_text(encoding="utf-8")


def test_expected_services_and_profiles():
    assert set(SERVICES) == {
        "postgres",
        "kafka",
        "kafka-init",
        "connect",
        "minio",
        "minio-init",
        "spark",
        "mlflow",
        "airflow",
        "prometheus",
        "grafana",
        "pushgateway",
        "statsd-exporter",
    }
    assert all(service.get("profiles") for service in SERVICES.values())


def test_ports_are_only_open_on_this_machine():
    for name, service in SERVICES.items():
        for port in service.get("ports", []):
            assert str(port).startswith("127.0.0.1:"), (name, port)


def test_images_are_pinned():
    for name, service in SERVICES.items():
        image = service.get("image")
        if image and "build" not in service:
            assert "@sha256:" in image or (
                ":" in image and not image.endswith(":latest")
            ), name


def test_long_running_services_have_a_memory_limit():
    for name, service in SERVICES.items():
        if not name.endswith("-init"):
            assert service.get("mem_limit"), name


def test_every_variable_is_documented():
    used = set(re.findall(r"(?<!\$)\$\{(\w+)", TEXT))
    assert used <= set(re.findall(r"^(\w+)=", EXAMPLE, re.MULTILINE))


def test_preparer_fills_every_secret_once(tmp_path):
    target = tmp_path / ".env"
    preparer(ROOT / ".env.example", target)
    content = target.read_text(encoding="utf-8")
    assert "changer_moi" not in content
    values = dict(line.split("=", 1) for line in content.splitlines() if "=" in line)
    assert len(values["AIRFLOW_FERNET_KEY"]) == 44
    assert values["POSTGRES_PASSWORD"] in values["POSTGRES_DSN"]
    with pytest.raises(FileExistsError):
        preparer(ROOT / ".env.example", target)
    assert target.read_text(encoding="utf-8") == content


def test_airflow_lance_spark_par_docker_exec():
    """C-05 : socket Docker monté, client Docker dans l'image, une commande par job de A."""
    airflow = SERVICES["airflow"]
    assert "/var/run/docker.sock:/var/run/docker.sock" in airflow["volumes"]
    dockerfile = (ROOT / "infra" / "airflow" / "Dockerfile").read_text(encoding="utf-8")
    assert "COPY --from=docker:" in dockerfile
    env = airflow["environment"]
    assert env["PUSHGATEWAY_URL"] == "http://pushgateway:9091"  # métriques des tâches (C-06)
    assert env["SMARTGRID_EXEC_PREFIX"] == "docker exec -w /work smartgrid-spark-1"
    for job, module in {
        "INGESTION_VERIFIER": "lakehouse.bronze.verifier",
        "BRONZE": "lakehouse.bronze.ingerer",
        "SILVER": "lakehouse.silver.construire",
        "QUALITE_SILVER": "quality.executer",
        "REJEU": "scripts.kappa_replay",
    }.items():
        commande = env[f"SMARTGRID_CMD_{job}"]
        assert commande.startswith(env["SMARTGRID_EXEC_PREFIX"]) and module in commande


def test_spark_a_le_pilote_jdbc_et_les_acces_postgres():
    dockerfile = (ROOT / "infra" / "spark" / "Dockerfile").read_text(encoding="utf-8")
    assert "postgresql-42." in dockerfile
    env = SERVICES["spark"]["environment"]
    assert {"POSTGRES_USER", "POSTGRES_PASSWORD", "POSTGRES_DB"} <= set(env)


def test_spark_demarre_sans_reseau():
    """delta-spark fait résoudre son paquet par Ivy : le cache est rempli dans l'image."""
    dockerfile = (ROOT / "infra" / "spark" / "Dockerfile").read_text(encoding="utf-8")
    assert "configure_spark_with_delta_pip" in dockerfile


def test_les_modules_appeles_par_le_parcours_de_bout_en_bout_existent():
    """`scripts/e2e.sh` ne doit appeler que des modules Python présents dans le dépôt."""
    script = (ROOT / "scripts" / "e2e.sh").read_text(encoding="utf-8")
    modules = set(re.findall(r"(?:-m|\$SPARK) ((?:[a-z0-9_]+\.)+[a-z0-9_]+)", script))
    assert "scripts.kappa_replay" in modules and "analytics.build" not in modules
    for module in modules:
        assert (ROOT / (module.replace(".", "/") + ".py")).exists(), module
