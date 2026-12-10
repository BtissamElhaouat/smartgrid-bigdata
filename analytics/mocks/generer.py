"""Mocks des tables Silver, conformes aux BROUILLONS des contrats C-02, C-03 et C-04.

Ces mocks permettent de développer la Gold sans attendre Silver. Ils seront remplacés
par les vraies tables `silver_*` de A dès que C-04 sera figé. Hypothèses faites, à
confirmer dans docs/decisions.md :

- silver_releve(compteur_id, mesure_ts, index_kwh, puissance_kw, tension_v, est_impute)
  * clé métier (compteur_id, mesure_ts) ; pas fixe de 15 min aligné sur :00/:15/:30/:45 ;
  * mesure_ts (UTC) = DÉBUT du pas ; puissance_kw = puissance active MOYENNE sur le pas.
- silver_compteur(compteur_id, poste_id, client_pseudo_id, date_mise_service, date_resiliation)
  * le contrat actif est déjà dénormalisé (un compteur = un client sur la période).
- silver_client(client_pseudo_id, type_client) : aucune donnée personnelle.
- silver_poste(poste_id, poste_nom, secteur, capacite_kva, latitude, longitude, date_mise_service)

Les courbes sont tracées en heure locale avec un décalage fixe (`decalage_local_h`). Le
Maroc est en UTC+0 permanent depuis le 20 septembre 2026 (décret n° 2.26.530, tzdata 2026c) :
la valeur par défaut est donc 0 pour la période simulée.
"""

from __future__ import annotations

import hashlib
import math
import random
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import types as T

TYPES_CLIENT = ("residentiel", "commercial", "industriel")

SCHEMA_RELEVE = T.StructType(
    [
        T.StructField("compteur_id", T.StringType(), False),
        T.StructField("mesure_ts", T.TimestampType(), False),
        T.StructField("index_kwh", T.DoubleType(), False),
        T.StructField("puissance_kw", T.DoubleType(), False),
        T.StructField("tension_v", T.DoubleType(), False),
        T.StructField("est_impute", T.BooleanType(), False),
    ]
)
SCHEMA_COMPTEUR = T.StructType(
    [
        T.StructField("compteur_id", T.StringType(), False),
        T.StructField("poste_id", T.StringType(), False),
        T.StructField("client_pseudo_id", T.StringType(), False),
        T.StructField("date_mise_service", T.DateType(), False),
        T.StructField("date_resiliation", T.DateType(), True),
    ]
)
SCHEMA_CLIENT = T.StructType(
    [
        T.StructField("client_pseudo_id", T.StringType(), False),
        T.StructField("type_client", T.StringType(), False),
    ]
)
SCHEMA_POSTE = T.StructType(
    [
        T.StructField("poste_id", T.StringType(), False),
        T.StructField("poste_nom", T.StringType(), False),
        T.StructField("secteur", T.StringType(), False),
        T.StructField("capacite_kva", T.DoubleType(), False),
        T.StructField("latitude", T.DoubleType(), False),
        T.StructField("longitude", T.DoubleType(), False),
        T.StructField("date_mise_service", T.DateType(), False),
    ]
)

# Mix de types de clients par secteur (fictif).
SECTEURS = {
    "centre": (0.55, 0.40, 0.05),
    "est": (0.40, 0.15, 0.45),
    "ouest": (0.80, 0.15, 0.05),
}


@dataclass(frozen=True)
class ConfigMock:
    """Taille du jeu simulé. Les valeurs par défaut restent légères (RAM limitée)."""

    nb_secteurs: int = 2
    postes_par_secteur: int = 3
    compteurs_par_poste: int = 20
    jours: int = 14
    debut: date = date(2026, 11, 23)  # un lundi
    pas_min: int = 15
    graine: int = 42
    taux_impute: float = 0.01
    # Postes en surcharge voulue : leur pic atteint ce multiple de la capacité.
    postes_sous_dimensionnes: tuple[int, ...] = (0,)
    pic_vs_capacite_surcharge: float = 1.12
    pic_vs_capacite_normal: float = 0.75
    facteur_puissance: float = 0.9
    decalage_local_h: int = (
        0  # heure locale = UTC + décalage (Maroc : 0 depuis le 20/09/2026)
    )


def pseudo_id(valeur: str) -> str:
    """Identifiant pseudonymisé fictif (imite le HMAC-SHA256 de la Silver de A)."""
    return hashlib.sha256(f"mock-sel:{valeur}".encode()).hexdigest()[:16]


def _puissance(type_client: str, heure_locale: float, jour_semaine: int) -> float:
    """Courbe de charge type, en kW, pour un client moyen (jour_semaine : 0 = lundi)."""
    weekend = jour_semaine >= 5

    def bosse(centre: float, largeur: float) -> float:
        return math.exp(-(((heure_locale - centre) / largeur) ** 2))

    if type_client == "residentiel":
        matin = 0.8 * bosse(7.5, 1.2) * (0.6 if weekend else 1.0)
        soir = 1.9 * bosse(20.0, 1.8)  # pointe du soir (hiver : éclairage, chauffage)
        journee = 0.5 * bosse(13.0, 3.0) * (1.5 if weekend else 0.6)
        return 0.3 + matin + journee + soir
    if type_client == "commercial":
        ouvert = 8 <= heure_locale < 20 and jour_semaine != 6
        niveau = (4.0 if jour_semaine == 5 else 6.0) if ouvert else 0.0
        return 0.8 + niveau + 1.0 * bosse(19.0, 1.0) * (1 if ouvert else 0)
    # industriel : deux équipes en semaine
    if not weekend and 6 <= heure_locale < 22:
        return 40.0
    return 10.0 if weekend else 8.0


def generer_donnees(cfg: ConfigMock = ConfigMock()) -> dict[str, list[tuple]]:
    """Génère les lignes Python des quatre tables Silver (déterministe pour une graine)."""
    rng = random.Random(cfg.graine)
    noms_secteurs = list(SECTEURS)[: cfg.nb_secteurs]
    debut_ts = datetime(cfg.debut.year, cfg.debut.month, cfg.debut.day, tzinfo=UTC)
    nb_pas = cfg.jours * 24 * 60 // cfg.pas_min
    pas_h = cfg.pas_min / 60
    meteo = [rng.uniform(0.9, 1.1) for _ in range(cfg.jours)]  # facteur journalier

    postes, compteurs, clients, releves = [], [], [], []
    num_poste = num_compteur = 0
    for i_sect, secteur in enumerate(noms_secteurs):
        mix = SECTEURS[secteur]
        for _ in range(cfg.postes_par_secteur):
            poste_id = f"P{num_poste + 1:03d}"
            charge_poste = [0.0] * nb_pas
            for i_cpt in range(cfg.compteurs_par_poste):
                num_compteur += 1
                compteur_id = f"C{num_compteur:05d}"
                type_client = rng.choices(TYPES_CLIENT, weights=mix)[0]
                client = pseudo_id(f"client-{num_compteur}")
                echelle = rng.uniform(0.7, 1.3)
                # Le dernier compteur du premier poste est mis en service le 3e jour.
                pas_debut = 0
                mise_service = date(2020, 1, 1) + timedelta(days=rng.randrange(0, 1500))
                if (
                    num_poste == 0
                    and i_cpt == cfg.compteurs_par_poste - 1
                    and cfg.jours > 2
                ):
                    mise_service = cfg.debut + timedelta(days=2)
                    pas_debut = 2 * 24 * 60 // cfg.pas_min
                compteurs.append((compteur_id, poste_id, client, mise_service, None))
                clients.append((client, type_client))
                index = rng.uniform(1_000, 50_000)
                for k in range(pas_debut, nb_pas):
                    ts = debut_ts + timedelta(minutes=k * cfg.pas_min)
                    locale = ts + timedelta(hours=cfg.decalage_local_h)
                    h = locale.hour + locale.minute / 60
                    p = _puissance(type_client, h, locale.weekday())
                    p *= (
                        echelle
                        * meteo[k * cfg.pas_min // 1440]
                        * max(0.0, rng.gauss(1.0, 0.08))
                    )
                    p = round(p, 3)
                    index = round(index + p * pas_h, 4)
                    tension = round(rng.gauss(230.0, 3.0), 1)
                    impute = rng.random() < cfg.taux_impute
                    # ts reste « aware » (UTC) : un datetime naïf serait interprété par
                    # PySpark dans le fuseau de la machine, d'où un décalage d'une heure.
                    releves.append((compteur_id, ts, index, p, tension, impute))
                    charge_poste[k] += p
            # Capacité calée sur le pic simulé : surcharge voulue ou marge confortable.
            ratio = (
                cfg.pic_vs_capacite_surcharge
                if num_poste in cfg.postes_sous_dimensionnes
                else cfg.pic_vs_capacite_normal
            )
            capacite_kva = round(max(charge_poste) / ratio / cfg.facteur_puissance, 1)
            postes.append(
                (
                    poste_id,
                    f"Poste {secteur.capitalize()} {num_poste + 1}",
                    secteur,
                    capacite_kva,
                    round(33.57 + 0.02 * i_sect + rng.uniform(-0.01, 0.01), 5),
                    round(-7.60 + 0.03 * num_poste + rng.uniform(-0.01, 0.01), 5),
                    date(2015, 1, 1),
                )
            )
            num_poste += 1
    return {
        "silver_releve": releves,
        "silver_compteur": compteurs,
        "silver_client": clients,
        "silver_poste": postes,
    }


SCHEMAS = {
    "silver_releve": SCHEMA_RELEVE,
    "silver_compteur": SCHEMA_COMPTEUR,
    "silver_client": SCHEMA_CLIENT,
    "silver_poste": SCHEMA_POSTE,
}


def creer_dataframes(
    spark: SparkSession, cfg: ConfigMock = ConfigMock()
) -> dict[str, DataFrame]:
    """Crée les DataFrames Silver simulés."""
    lignes = generer_donnees(cfg)
    return {nom: spark.createDataFrame(lignes[nom], SCHEMAS[nom]) for nom in SCHEMAS}


def enregistrer_vues(
    spark: SparkSession, cfg: ConfigMock = ConfigMock()
) -> dict[str, DataFrame]:
    """Enregistre les mocks comme vues temporaires `silver_*` (même nom que les vraies tables)."""
    dfs = creer_dataframes(spark, cfg)
    for nom, df in dfs.items():
        df.cache().createOrReplaceTempView(nom)
    return dfs
