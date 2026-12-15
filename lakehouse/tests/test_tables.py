from pathlib import Path

import yaml

from ingestion.debezium import connecteur
from lakehouse.bronze import tables

ROOT = Path(__file__).resolve().parents[2]
ENV = {"POSTGRES_USER": "u", "POSTGRES_PASSWORD": "p", "POSTGRES_DB": "d"}


def test_correspondance_topics_tables():
    assert tables.table_du_topic("releve") == "bronze_kafka_releve"
    assert tables.table_du_topic("smartgrid.public.client") == "bronze_cdc_client"
    assert tables.table_du_topic("smartgrid.public.inconnue") is None
    assert tables.table_du_topic("connect_offsets") is None
    for table in tables.toutes_les_tables():
        assert tables.table_du_topic(tables.topic_de_la_table(table)) == table


def test_les_topics_du_connecteur_sont_ceux_de_bronze():
    assert set(connecteur.topics()) == {
        tables.topic_de_la_table(t) for t in tables.toutes_les_tables()
    } - {"releve"}


def test_les_topics_du_connecteur_sont_crees_par_le_compose():
    texte = yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    commande = "\n".join(texte["services"]["kafka-init"]["command"])
    assert "retention.ms=-1" in commande
    assert "creer releve 3" in commande
    for entite in connecteur.TABLES:
        assert entite in commande


def test_config_du_connecteur():
    config = connecteur.construire_config(ENV)
    assert config["database.hostname"] == "postgres"
    assert config["table.include.list"].split(",") == [
        f"public.{t}" for t in connecteur.TABLES
    ]
    assert config["topic.prefix"] == "smartgrid"
    assert config["value.converter.schemas.enable"] == "false"
