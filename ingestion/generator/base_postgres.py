"""Chargement des tables de référence et mutations qui alimentent le CDC."""

import uuid

import numpy as np

from .reference import INTERVENTION_TYPES

SCHEMA = {
    "poste": "poste_id text PRIMARY KEY, poste_nom text NOT NULL, secteur text NOT NULL, "
    "capacite_kva double precision NOT NULL, latitude double precision NOT NULL, "
    "longitude double precision NOT NULL, date_mise_service date NOT NULL",
    "client": "client_id text PRIMARY KEY, prenom text, nom text, cin text, adresse text, "
    "telephone text, email text, type_client text NOT NULL",
    "contrat": "contrat_id text PRIMARY KEY, client_id text NOT NULL REFERENCES client, "
    "puissance_souscrite_kva integer NOT NULL, date_debut date NOT NULL, date_fin date, "
    "statut text NOT NULL",
    "compteur": "compteur_id text PRIMARY KEY, contrat_id text NOT NULL REFERENCES contrat, "
    "poste_id text NOT NULL REFERENCES poste, date_mise_service date NOT NULL, date_resiliation date",
    "intervention": "intervention_id text PRIMARY KEY, compteur_id text NOT NULL REFERENCES compteur, "
    "type_intervention text NOT NULL, date_ouverture date NOT NULL, date_cloture date, statut text NOT NULL",
}

TOGGLE_CONTRACT = (
    "UPDATE contrat SET statut = CASE statut WHEN 'actif' THEN 'suspendu' ELSE 'actif' END "
    "WHERE contrat_id = (SELECT contrat_id FROM contrat ORDER BY random() LIMIT 1)"
)
OPEN_INTERVENTION = (
    "INSERT INTO intervention (intervention_id, compteur_id, type_intervention, date_ouverture, statut) "
    "SELECT %s, compteur_id, %s, CURRENT_DATE, 'ouverte' FROM compteur ORDER BY random() LIMIT 1"
)
CLOSE_INTERVENTION = (
    "UPDATE intervention SET statut = 'cloturee', date_cloture = CURRENT_DATE "
    "WHERE intervention_id = (SELECT intervention_id FROM intervention "
    "WHERE statut = 'ouverte' ORDER BY random() LIMIT 1)"
)


def load_reference(conn, ref: dict) -> None:
    """Crée les tables si besoin et remplace leur contenu en une transaction."""
    with conn.cursor() as cur:
        for table, columns in SCHEMA.items():
            cur.execute(f"CREATE TABLE IF NOT EXISTS {table} ({columns})")
            # Le CDC (Debezium) publie ainsi la ligne complète « avant » une modification.
            cur.execute(f"ALTER TABLE {table} REPLICA IDENTITY FULL")
        cur.execute(f"TRUNCATE {', '.join(SCHEMA)}")
        for table in SCHEMA:
            frame = ref[table].astype(object)
            frame = frame.where(frame.notna(), None)
            names = ", ".join(frame.columns)
            marks = ", ".join(["%s"] * len(frame.columns))
            cur.executemany(
                f"INSERT INTO {table} ({names}) VALUES ({marks})", frame.values.tolist()
            )
    conn.commit()


def mutate(conn, count: int) -> int:
    """Applique `count` changements : statut d'un contrat, ouverture ou clôture d'une intervention."""
    rng = np.random.default_rng()

    def open_one(cur):
        cur.execute(
            OPEN_INTERVENTION,
            (f"INT-{uuid.uuid4().hex[:12]}", str(rng.choice(INTERVENTION_TYPES))),
        )

    with conn.cursor() as cur:
        for _ in range(count):
            action = rng.integers(3)
            if action == 0:
                cur.execute(TOGGLE_CONTRACT)
            elif action == 1:
                open_one(cur)
            else:
                cur.execute(CLOSE_INTERVENTION)
                if cur.rowcount == 0:
                    open_one(cur)
    conn.commit()
    return count
