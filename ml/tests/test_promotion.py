"""Règle de promotion du modèle (sans Spark)."""

import math

from ml.entrainement import decision_promotion


def _m(mae: float, rappel: float) -> dict[str, float]:
    return {"mae_kw": mae, "rappel_surcharge": rappel}


def test_promu_si_meilleur_sur_mae_et_rappel():
    assert decision_promotion(_m(1.1, 0.87), _m(11.5, 0.35))[0]


def test_refuse_si_mae_moins_bonne():
    promu, motif = decision_promotion(_m(12.0, 0.9), _m(11.5, 0.35))
    assert not promu and "MAE" in motif


def test_refuse_si_detecte_moins_de_surcharges_malgre_une_meilleure_mae():
    promu, motif = decision_promotion(_m(5.0, 0.40), _m(11.5, 0.60))
    assert not promu and "moins de surcharges" in motif


def test_egalite_de_rappel_acceptee():
    assert decision_promotion(_m(5.0, 0.5), _m(11.5, 0.5))[0]


def test_sans_surcharge_en_test_seule_la_mae_compte():
    assert decision_promotion(_m(5.0, math.nan), _m(11.5, math.nan))[0]
