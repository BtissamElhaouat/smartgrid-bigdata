"""Paramètres de la couche Gold.

Les valeurs par défaut reprennent le brouillon P-01 de docs/decisions.md. Les points
encore ouverts (seuils, tranches horaires, facteur de puissance) sont tous ici, pour
pouvoir les changer sans toucher au SQL.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass

# Jours fériés civils marocains à date fixe (MM-jj). Les fêtes religieuses, qui
# suivent le calendrier lunaire, ne sont pas prises en compte (limite documentée).
FERIES_FIXES = (
    "01-01",  # Nouvel an
    "01-11",  # Manifeste de l'indépendance
    "01-14",  # Nouvel an amazigh
    "05-01",  # Fête du travail
    "07-30",  # Fête du trône
    "08-14",  # Allégeance Oued Eddahab
    "08-20",  # Révolution du roi et du peuple
    "08-21",  # Fête de la jeunesse
    "11-06",  # Marche verte
    "11-18",  # Fête de l'indépendance
)


@dataclass(frozen=True)
class ParametresGold:
    """Paramètres métier et techniques de la construction de la Gold."""

    # Pas des relevés en minutes (C-02, hypothèse).
    pas_min: int = 15
    # Taux de charge (%) à partir duquel il y a surcharge, puis alerte.
    seuil_surcharge_pct: float = 100.0
    seuil_alerte_pct: float = 90.0
    # cos(phi) pour convertir les kVA en kW (C-03, hypothèse).
    facteur_puissance: float = 0.9
    fuseau: str = "Africa/Casablanca"
    # Tranches horaires en heure locale : [début, fin[. Le reste est « creuse ».
    pleine_debut: int = 7
    pleine_fin: int = 18
    pointe_debut: int = 18
    pointe_fin: int = 22

    def __post_init__(self) -> None:
        if 60 % self.pas_min != 0:
            raise ValueError("pas_min doit diviser 60")
        if not 0 < self.facteur_puissance <= 1:
            raise ValueError("facteur_puissance doit être dans ]0, 1]")
        if self.seuil_alerte_pct > self.seuil_surcharge_pct:
            raise ValueError(
                "le seuil d'alerte doit être inférieur ou égal au seuil de surcharge"
            )

    def variables_sql(self) -> dict[str, str]:
        """Variables substituées dans les fichiers SQL (${nom})."""
        valeurs = {cle: str(val) for cle, val in asdict(self).items()}
        valeurs["pas_h"] = repr(self.pas_min / 60)
        valeurs["pas_s"] = str(self.pas_min * 60)
        valeurs["pas_par_heure"] = str(60 // self.pas_min)
        valeurs["feries"] = ", ".join(f"'{j}'" for j in FERIES_FIXES)
        return valeurs
