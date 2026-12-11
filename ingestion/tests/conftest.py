import pytest

from ingestion.generator.config import load_config
from ingestion.generator.reference import build_reference, meter_attributes

CONFIG = "ingestion/generator/config.yaml"


@pytest.fixture
def cfg(tmp_path):
    return load_config(CONFIG, postes=4, compteurs=40, dossier_donnees=tmp_path)


@pytest.fixture
def ref(cfg):
    return build_reference(cfg)


@pytest.fixture
def attrs(cfg, ref):
    return meter_attributes(cfg, ref)
