"""Les rôles sont appliqués dans un vrai Postgres 16 (conteneur jetable, tables de C-03 vides)."""

import shutil
import subprocess
import time
import uuid
from pathlib import Path

import pytest

from ingestion.generator.base_postgres import SCHEMA

SCRIPT = Path(__file__).resolve().parents[1] / "roles" / "postgres_roles.sql"
IMAGE = "postgres:16-alpine"


def _docker_disponible() -> bool:
    if not shutil.which("docker"):
        return False
    return (
        subprocess.run(["docker", "info"], check=False, capture_output=True).returncode
        == 0
    )


pytestmark = pytest.mark.skipif(not _docker_disponible(), reason="Docker indisponible")


@pytest.fixture(scope="module")
def psql():
    nom = f"sg-test-roles-{uuid.uuid4().hex[:8]}"
    subprocess.run(
        [
            "docker",
            "run",
            "-d",
            "--rm",
            "--name",
            nom,
            "-e",
            "POSTGRES_PASSWORD=test",
            IMAGE,
        ],
        check=True,
        capture_output=True,
    )

    def executer(sql: str, utilisateur: str = "postgres") -> str:
        res = subprocess.run(
            [
                "docker",
                "exec",
                "-i",
                nom,
                "psql",
                "-U",
                utilisateur,
                "-d",
                "postgres",
                "-v",
                "ON_ERROR_STOP=1",
                "-qtA",
            ],
            check=False,
            input=sql,
            capture_output=True,
            text=True,
            encoding="utf-8",
        )
        if res.returncode:
            raise RuntimeError(res.stderr)
        return res.stdout.strip()

    try:
        for _ in range(60):
            if (
                subprocess.run(
                    ["docker", "exec", nom, "pg_isready", "-U", "postgres"],
                    check=False,
                    capture_output=True,
                ).returncode
                == 0
            ):
                break
            time.sleep(1)
        time.sleep(2)  # fin du script d'initialisation de l'image
        executer(";\n".join(f"CREATE TABLE {t} ({c})" for t, c in SCHEMA.items()) + ";")
        script = SCRIPT.read_text(encoding="utf-8")
        executer(script)
        executer(script)  # idempotent
        for role in (
            "sg_application",
            "sg_cdc",
            "sg_service_client",
            "sg_ecriture_gold",
            "sg_lecture_publication",
        ):
            executer(f"CREATE ROLE u_{role} LOGIN IN ROLE {role};")
        executer("CREATE ROLE u_inconnu LOGIN;")
        yield executer
    finally:
        subprocess.run(["docker", "rm", "-f", nom], check=False, capture_output=True)


def _droit(psql, expression: str) -> bool:
    return psql(f"SELECT {expression};") == "t"


def test_application_ecrit_mais_ne_modifie_pas_le_schema(psql):
    assert _droit(psql, "has_table_privilege('u_sg_application', 'client', 'INSERT')")
    assert not _droit(
        psql, "has_schema_privilege('u_sg_application', 'public', 'CREATE')"
    )


def test_cdc_en_lecture_seule(psql):
    assert _droit(psql, "has_table_privilege('u_sg_cdc', 'client', 'SELECT')")
    assert not _droit(psql, "has_table_privilege('u_sg_cdc', 'client', 'UPDATE')")


def test_service_client_limite_a_l_identite(psql):
    assert _droit(
        psql, "has_column_privilege('u_sg_service_client', 'client', 'cin', 'UPDATE')"
    )
    assert not _droit(
        psql,
        "has_column_privilege('u_sg_service_client', 'client', 'client_id', 'UPDATE')",
    )
    assert not _droit(
        psql, "has_table_privilege('u_sg_service_client', 'contrat', 'SELECT')"
    )
    assert not _droit(
        psql, "has_table_privilege('u_sg_service_client', 'client', 'DELETE')"
    )


def test_power_bi_ne_voit_que_la_publication(psql):
    assert not _droit(
        psql, "has_schema_privilege('u_sg_lecture_publication', 'gold', 'USAGE')"
    )
    assert not _droit(
        psql, "has_table_privilege('u_sg_lecture_publication', 'client', 'SELECT')"
    )
    # Une vue créée plus tard par le job d'export est lisible sans nouveau GRANT.
    psql(
        "SET ROLE sg_ecriture_gold;"
        "CREATE TABLE gold.t (poste_id text, nb_compteurs_actifs int);"
        "CREATE VIEW publication.v AS SELECT * FROM gold.t WHERE nb_compteurs_actifs >= 3;"
    )
    assert _droit(
        psql,
        "has_table_privilege('u_sg_lecture_publication', 'publication.v', 'SELECT')",
    )
    assert not _droit(
        psql, "has_table_privilege('u_sg_lecture_publication', 'gold.t', 'SELECT')"
    )


def test_compte_sans_role_ne_lit_rien(psql):
    for table in SCHEMA:
        assert not _droit(
            psql, f"has_table_privilege('u_inconnu', '{table}', 'SELECT')"
        )
