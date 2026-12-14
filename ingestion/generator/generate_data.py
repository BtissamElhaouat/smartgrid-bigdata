"""Point d'entrée : python -m ingestion.generator.generate_data <commande>."""

import argparse
import os
import sys
from datetime import date
from pathlib import Path

import psycopg
from confluent_kafka import KafkaException
from dotenv import load_dotenv

from .base_postgres import load_reference, mutate
from .config import load_config
from .direct import publier, run_live
from .historique import run_history
from .reference import build_reference
from .sinks import JsonlSink, KafkaSink, StdoutSink

DEFAULT_CONFIG = Path(__file__).with_name("config.yaml")


class _Parser(argparse.ArgumentParser):
    """Un argument invalide est une erreur technique (1), pas un échec qualité (2)."""

    def error(self, message):
        self.print_usage(sys.stderr)
        self.exit(1, f"erreur : {message}\n")


def _parser() -> argparse.ArgumentParser:
    parser = _Parser(prog="generate_data")
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    commands = parser.add_subparsers(dest="command", required=True)
    tables = commands.add_parser("reference", help="écrit les cinq tables de référence")
    tables.add_argument(
        "--postgres", action="store_true", help="charge aussi les tables dans Postgres"
    )
    commands.add_parser("historique", help="écrit l'historique des relevés")
    live = commands.add_parser(
        "direct", help="envoie les relevés qui suivent l'historique"
    )
    live.add_argument("--sink", choices=["stdout", "jsonl", "kafka"], default="stdout")
    live.add_argument(
        "--slots", type=int, help="nombre de quarts d'heure (sans fin par défaut)"
    )
    live.add_argument(
        "--speed", type=float, default=900, help="900 = un quart d'heure par seconde"
    )
    past = commands.add_parser(
        "publier", help="envoie une période de l'historique dans Kafka"
    )
    past.add_argument(
        "--date-debut", dest="start", type=date.fromisoformat, required=True
    )
    past.add_argument("--date-fin", dest="end", type=date.fromisoformat, required=True)
    changes = commands.add_parser(
        "muter", help="modifie des contrats et interventions (CDC)"
    )
    changes.add_argument("--count", type=int, default=10)
    return parser


def _env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"variable {name} manquante (voir .env.example)")
    return value


def _sink(cfg, name):
    if name == "kafka":
        return KafkaSink(_env("KAFKA_BOOTSTRAP_SERVERS"))
    if name == "jsonl":
        return JsonlSink(cfg.dossier_donnees / "direct" / "evenements.jsonl")
    return StdoutSink()


def _reference(cfg, args) -> None:
    folder = cfg.dossier_donnees / "reference"
    folder.mkdir(parents=True, exist_ok=True)
    ref = build_reference(cfg)
    for name, table in ref.items():
        table.to_csv(folder / f"{name}.csv", index=False)
    print(f"tables de référence écrites dans {folder}")
    if args.postgres:
        with psycopg.connect(_env("POSTGRES_DSN")) as conn:
            load_reference(conn, ref)
        print("tables chargées dans Postgres")


def _historique(cfg, args) -> None:
    print(
        f"{run_history(cfg):,} relevés écrits dans {cfg.dossier_donnees / 'historique'}"
    )


def _direct(cfg, args) -> None:
    sink = _sink(cfg, args.sink)
    try:
        run_live(cfg, sink, slots=args.slots, speed=args.speed)
    except KeyboardInterrupt:
        pass
    finally:
        sink.close()


def _publier(cfg, args) -> None:
    print(
        f"{publier(cfg, _sink(cfg, 'kafka'), args.start, args.end):,} relevés publiés"
    )


def _muter(cfg, args) -> None:
    with psycopg.connect(_env("POSTGRES_DSN")) as conn:
        print(f"{mutate(conn, args.count)} changements appliqués")


COMMANDS = {
    "reference": _reference,
    "historique": _historique,
    "direct": _direct,
    "publier": _publier,
    "muter": _muter,
}


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    load_dotenv(".env")
    try:
        COMMANDS[args.command](load_config(args.config), args)
    except (ValueError, RuntimeError, OSError, psycopg.Error, KafkaException) as error:
        print(f"erreur : {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
