import pytest

from ingestion.generator.base_postgres import load_reference, mutate
from ingestion.generator.generate_data import main

TABLES = ["poste", "client", "contrat", "compteur", "intervention"]


class FakeCursor:
    def __init__(self, log, rowcount):
        self.log, self.rowcount = log, rowcount

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def execute(self, query, params=None):
        self.log.append((query, params))

    def executemany(self, query, rows):
        self.log.append((query, list(rows)))


class FakeConnection:
    def __init__(self, rowcount=1):
        self.log, self.rowcount, self.commits = [], rowcount, 0

    def cursor(self):
        return FakeCursor(self.log, self.rowcount)

    def commit(self):
        self.commits += 1


def test_load_creates_in_dependency_order_then_replaces_content(ref):
    conn = FakeConnection()
    load_reference(conn, ref)
    queries = [query for query, _ in conn.log]
    created = [
        q.split("(")[0].split()[-1] for q in queries if q.startswith("CREATE TABLE")
    ]
    assert created == TABLES
    replicas = [q for q in queries if q.endswith("REPLICA IDENTITY FULL")]
    assert [q.split()[2] for q in replicas] == TABLES  # CDC : ligne « avant » complète
    truncate = queries.index(next(q for q in queries if q.startswith("TRUNCATE")))
    # création et réplication de toutes les tables, avant de vider
    assert truncate == 2 * len(TABLES)
    inserts = [(q, rows) for q, rows in conn.log if q.startswith("INSERT")]
    assert [q.split()[2] for q, _ in inserts] == TABLES
    assert [len(rows) for _, rows in inserts] == [len(ref[name]) for name in TABLES]
    assert conn.commits == 1


def test_values_are_passed_as_parameters(ref):
    conn = FakeConnection()
    load_reference(conn, ref)
    name = ref["client"].nom.iloc[0]
    assert not any(name in query for query, _ in conn.log)
    _, rows = next((q, r) for q, r in conn.log if q.startswith("INSERT INTO client"))
    assert rows[0][2] == name
    assert type(rows[0][2]) is str


def test_mutate_makes_exactly_count_changes():
    conn = FakeConnection()
    assert mutate(conn, 30) == 30
    assert len(conn.log) == 30
    assert conn.commits == 1


def test_mutate_opens_an_intervention_when_none_can_be_closed():
    conn = FakeConnection(rowcount=0)
    mutate(conn, 30)
    closes = sum("date_cloture = CURRENT_DATE" in query for query, _ in conn.log)
    assert closes > 0
    assert len(conn.log) == 30 + closes


@pytest.mark.parametrize(
    "argv", [["reference", "--postgres"], ["muter", "--count", "1"]]
)
def test_cli_names_the_missing_postgres_variable(argv, tmp_path, capsys, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("POSTGRES_DSN", raising=False)
    assert main(argv) == 1
    assert "POSTGRES_DSN" in capsys.readouterr().err


def test_cli_reports_an_unreachable_database(tmp_path, capsys, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("POSTGRES_DSN", "host=127.0.0.1 port=1 connect_timeout=2")
    assert main(["muter", "--count", "1"]) == 1
    assert "erreur" in capsys.readouterr().err
