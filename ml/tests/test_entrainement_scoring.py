"""Entraînement, scoring et point d'entrée, sur un petit jeu de mocks."""

from __future__ import annotations

import math

import mlflow
import pytest

from analytics.gold.pipeline import construire_gold
from analytics.mocks.generer import ConfigMock, enregistrer_vues
from ml import suivi
from ml.config import ParametresML
from ml.entrainement import decouper, entrainer
from ml.features import FEATURES, cibles_historiques, construire_features
from ml.pipeline import _arguments, main, utilise_delta
from ml.scoring import COLONNES_ML_RESULTS, instants_scoring, scorer

PARAMS = ParametresML(jours_validation=2, jours_test=2, gbt_iterations=10)
MOCK = ConfigMock(jours=14, compteurs_par_poste=3, postes_sous_dimensionnes=(0, 3))


@pytest.fixture(scope="module")
def gold_mock(spark):
    enregistrer_vues(spark, MOCK)
    construire_gold(spark)
    return spark


@pytest.fixture(scope="module")
def resultat(gold_mock):
    return entrainer(gold_mock, PARAMS, suivre=False)


def test_decoupage_temporel_sans_chevauchement(gold_mock):
    donnees = construire_features(gold_mock, cibles_historiques(gold_mock)).dropna(
        subset=list(FEATURES)
    )
    train, val, test, bornes = decouper(donnees, PARAMS)
    agg = "CAST(min(heure_ts) AS STRING) AS mini, CAST(max(heure_ts) AS STRING) AS maxi"
    t, v, s = (d.selectExpr(*agg.split(", ")).first() for d in (train, val, test))
    assert t.maxi < bornes["debut_validation"] <= v.mini
    assert v.maxi < bornes["debut_test"] <= s.mini
    assert (
        bornes["debut_test"] == "2026-12-05 00:00:00"
    )  # 14 jours depuis le 23/11, 2 jours de test


def test_entrainement(resultat):
    assert min(resultat.effectifs.values()) > 0
    assert resultat.seuil_decision_pct in (
        *PARAMS.grille_seuils_pct,
        PARAMS.seuil_surcharge_pct,
    )
    for cle in ("test_mae_kw", "test_rmse_kw", "naif_test_mae_kw"):
        assert not math.isnan(resultat.metriques[cle]), cle
    assert sum(resultat.importances.values()) == pytest.approx(1.0)
    assert set(resultat.importances) == set(FEATURES)


def test_scoring_format_ml_results(gold_mock, resultat):
    t = instants_scoring(gold_mock, 0)[0]
    df = scorer(
        gold_mock,
        resultat.modele,
        resultat.seuil_decision_pct,
        t,
        PARAMS,
        "v-test",
        None,
    )
    assert tuple(df.columns) == COLONNES_ML_RESULTS
    lignes = df.collect()
    nb_postes = MOCK.nb_secteurs * MOCK.postes_par_secteur
    assert len(lignes) == 24 * nb_postes
    assert sorted({r.horizon_h for r in lignes}) == list(range(1, 25))
    assert all(r.charge_reelle_kw is None for r in lignes)  # futur : pas encore observé


def test_backtest_identique_a_un_scoring_a_l_epoque(gold_mock, resultat):
    """Un scoring à une date passée n'utilise pas les données postérieures (anti-fuite)."""
    t_passe = instants_scoring(gold_mock, 1)[0]
    complet = scorer(gold_mock, resultat.modele, 100, t_passe, PARAMS, "v", None)
    # On supprime de la Gold tout ce qui suit t_passe, puis on refait le même scoring.
    gold_mock.sql(
        f"SELECT * FROM gold_fact_charge_poste_horaire WHERE heure_ts < TIMESTAMP '{t_passe}'"
    ).cache().createOrReplaceTempView("ml_tmp_tronque")
    complet_pd = {
        (r.poste_id, r.horizon_h): r.taux_charge_prevu_pct for r in complet.collect()
    }
    assert all(
        r.charge_reelle_kw is not None for r in complet.collect()
    )  # passé : réel connu
    original = gold_mock.table("gold_fact_charge_poste_horaire")
    try:
        gold_mock.table("ml_tmp_tronque").createOrReplaceTempView(
            "gold_fact_charge_poste_horaire"
        )
        tronque = scorer(
            gold_mock, resultat.modele, 100, t_passe, PARAMS, "v", None
        ).collect()
    finally:
        original.createOrReplaceTempView("gold_fact_charge_poste_horaire")
    assert {
        (r.poste_id, r.horizon_h): r.taux_charge_prevu_pct for r in tronque
    } == complet_pd


def test_pipeline_journalise_dans_mlflow(spark, tmp_path, monkeypatch):
    monkeypatch.delenv("MLFLOW_TRACKING_URI", raising=False)
    monkeypatch.setattr(suivi, "DOSSIER_LOCAL", tmp_path)
    code = main(
        ["--source", "mock", "--mock-jours", "14", "--mock-compteurs-par-poste", "3"]
    )
    assert code == 0
    runs = mlflow.search_runs(experiment_names=[ParametresML().experience])
    assert len(runs) == 1
    assert runs.iloc[0]["metrics.test_mae_kw"] > 0
    assert "metrics.naif_test_mae_kw" in runs.columns


def test_pipeline_historique_insuffisant_renvoie_2(spark):
    assert (
        main(
            [
                "--source",
                "mock",
                "--mock-jours",
                "8",
                "--mock-compteurs-par-poste",
                "2",
                "--sans-mlflow",
            ]
        )
        == 2
    )


@pytest.mark.parametrize(
    ("argv", "attendu"),
    [
        (["--source", "mock"], False),
        (["--source", "mock", "--sortie", "delta"], True),
        # Entraînement Airflow : lecture de la Gold en Delta, sortie console (bug du 11/12).
        (["--source", "gold", "--chemin-delta", "/d", "--etape", "entrainement"], True),
        (["--source", "gold"], False),  # tables du catalogue
    ],
)
def test_delta_active_aussi_pour_lire_la_gold(argv, attendu):
    assert utilise_delta(_arguments(argv)) is attendu
