"""Crée .env à partir de .env.example avec des secrets locaux aléatoires."""

from __future__ import annotations

import argparse
import base64
import secrets
import sys
from pathlib import Path

PLACEHOLDER = "changer_moi"


def preparer(example: Path, target: Path) -> None:
    """Écrit `target` ; refuse d'écraser un fichier existant."""
    if target.exists():
        raise FileExistsError(f"{target} existe déjà : rien n'a été modifié")
    values: dict[str, str] = {}
    lines = []
    for line in example.read_text(encoding="utf-8").splitlines():
        name, separator, value = line.partition("=")
        if separator and not line.startswith("#"):
            if value == PLACEHOLDER:
                value = secrets.token_hex(16)
                if name == "AIRFLOW_FERNET_KEY":
                    value = base64.urlsafe_b64encode(secrets.token_bytes(32)).decode()
            for known, secret in values.items():
                value = value.replace("${" + known + "}", secret)
            values[name] = value
            line = f"{name}={value}"
        lines.append(line)
    target.write_text("\n".join(lines) + "\n", encoding="utf-8")


def main() -> int:
    argparse.ArgumentParser(description=__doc__).parse_args()
    try:
        preparer(Path(".env.example"), Path(".env"))
    except OSError as error:
        print(f"erreur : {error}", file=sys.stderr)
        return 1
    print(".env créé avec des secrets locaux aléatoires")
    return 0


if __name__ == "__main__":
    sys.exit(main())
