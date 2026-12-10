"""Paramètres de la phase 6 : prévision de charge à 24 h et détection de surcharge."""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True)
class ParametresML:
    """Paramètres du modèle, du découpage temporel et de la décision de surcharge."""

    horizon_h: int = 24
    # Seuil métier de surcharge (taux de charge, %) : identique à la Gold (P-01).
    seuil_surcharge_pct: float = 100.0
    # Seuils de DÉCISION candidats : prévoir « surcharge » un peu sous 100 % augmente le
    # rappel. Le seuil retenu est celui qui maximise le F-bêta sur la validation.
    grille_seuils_pct: tuple[float, ...] = tuple(float(s) for s in range(80, 101, 2))
    beta: float = 2.0  # bêta = 2 : le rappel compte deux fois plus que la précision
    # Découpage temporel (jours UTC complets, en fin de période).
    jours_validation: int = 2
    jours_test: int = 3
    # GBTRegressor (Spark MLlib).
    gbt_profondeur: int = 5
    gbt_iterations: int = 60
    gbt_pas: float = 0.1
    graine: int = 42
    fuseau: str = "Africa/Casablanca"
    nom_modele: str = "prevision_charge_poste"
    experience: str = "prevision_charge_poste"
    alias_production: str = "champion"
    etiquettes: dict[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.horizon_h < 1 or self.horizon_h > 24:
            raise ValueError(
                "horizon_h doit être entre 1 et 24 (les variables ont un retard ≥ 24 h)"
            )
        if self.jours_validation < 1 or self.jours_test < 1:
            raise ValueError(
                "il faut au moins un jour de validation et un jour de test"
            )
