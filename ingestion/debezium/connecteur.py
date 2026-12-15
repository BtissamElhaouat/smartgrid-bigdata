"""Enregistrement du connecteur Debezium (CDC Postgres vers Kafka).

    python -m ingestion.debezium.connecteur

Le connecteur lit le journal WAL de Postgres (décodage logique `pgoutput`) et publie chaque
changement des tables de C-03 dans le topic `smartgrid.public.<table>`. L'enregistrement est
idempotent : `PUT /connectors/<nom>/config` crée le connecteur ou met sa configuration à jour.

Codes de retour : 0 connecteur en marche, 1 erreur technique, 2 connecteur enregistré mais en échec.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.request

from dotenv import load_dotenv

NOM = "smartgrid-postgres"
PREFIXE = "smartgrid"
TABLES = ("poste", "client", "contrat", "compteur", "intervention")


def topics() -> list[str]:
    """Topics produits par le connecteur (créés d'avance par `kafka-init`, rétention illimitée)."""
    return [f"{PREFIXE}.public.{table}" for table in TABLES]


def construire_config(env: dict[str, str]) -> dict[str, str]:
    """Configuration du connecteur. Les identifiants viennent de l'environnement, jamais du dépôt."""
    return {
        "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
        "plugin.name": "pgoutput",
        # Adresse vue depuis le conteneur Connect, pas depuis le PC hôte.
        "database.hostname": env.get("DEBEZIUM_POSTGRES_HOST", "postgres"),
        "database.port": "5432",
        "database.user": env["POSTGRES_USER"],
        "database.password": env["POSTGRES_PASSWORD"],
        "database.dbname": env["POSTGRES_DB"],
        "topic.prefix": PREFIXE,
        "table.include.list": ",".join(f"public.{table}" for table in TABLES),
        "slot.name": "smartgrid_debezium",
        "publication.name": "smartgrid_publication",
        "publication.autocreate.mode": "filtered",
        # Instantané initial des cinq tables, puis les changements au fil de l'eau.
        "snapshot.mode": "initial",
        "tombstones.on.delete": "false",
        # Les doubles restent des nombres JSON ; les dates arrivent en jours depuis 1970.
        "decimal.handling.mode": "double",
        "key.converter": "org.apache.kafka.connect.json.JsonConverter",
        "key.converter.schemas.enable": "false",
        "value.converter": "org.apache.kafka.connect.json.JsonConverter",
        "value.converter.schemas.enable": "false",
    }


def _requete(url: str, methode: str = "GET", corps: dict | None = None):
    donnees = json.dumps(corps).encode() if corps is not None else None
    requete = urllib.request.Request(
        url, data=donnees, method=methode, headers={"Content-Type": "application/json"}
    )
    with urllib.request.urlopen(requete, timeout=15) as reponse:
        texte = reponse.read().decode()
    return json.loads(texte) if texte else None


def attendre_connect(url: str, delai: float = 120) -> None:
    fin = time.monotonic() + delai
    while True:
        try:
            _requete(f"{url}/connectors")
            return
        except (urllib.error.URLError, OSError) as erreur:
            if time.monotonic() > fin:
                raise RuntimeError(
                    f"Kafka Connect injoignable sur {url} : {erreur}"
                ) from erreur
            time.sleep(3)


def enregistrer(url: str, config: dict[str, str]) -> None:
    _requete(f"{url}/connectors/{NOM}/config", "PUT", config)


def etat(url: str) -> str:
    """`RUNNING` quand le connecteur et sa tâche tournent, sinon l'état du premier élément fautif."""
    reponse = _requete(f"{url}/connectors/{NOM}/status")
    etats = [reponse["connector"]["state"]] + [t["state"] for t in reponse["tasks"]]
    if not reponse["tasks"]:
        return "SANS_TACHE"
    return next((e for e in etats if e != "RUNNING"), "RUNNING")


def attendre_en_marche(url: str, delai: float = 60) -> str:
    fin = time.monotonic() + delai
    while True:
        try:
            courant = etat(url)
        except (
            urllib.error.HTTPError
        ):  # le statut n'existe pas encore juste après la création
            courant = "INCONNU"
        if courant == "RUNNING" or time.monotonic() > fin:
            return courant
        time.sleep(2)


def main(argv: list[str] | None = None) -> int:
    load_dotenv(".env")
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument(
        "--url",
        default=os.environ.get("CONNECT_URL", "http://127.0.0.1:8083"),
        help="adresse de Kafka Connect (défaut : CONNECT_URL ou http://127.0.0.1:8083)",
    )
    args = parser.parse_args(argv)
    try:
        config = construire_config(dict(os.environ))
        attendre_connect(args.url)
        enregistrer(args.url, config)
        courant = attendre_en_marche(args.url)
    except (KeyError, RuntimeError, urllib.error.URLError, OSError) as erreur:
        print(f"erreur technique : {erreur!r}", file=sys.stderr)
        return 1
    print(f"connecteur {NOM} : {courant}")
    return 0 if courant == "RUNNING" else 2


if __name__ == "__main__":
    sys.exit(main())
