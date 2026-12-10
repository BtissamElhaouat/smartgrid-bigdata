"""Prévision de charge à 24 h et détection de surcharge (phase 6, propriétaire : B)."""

import os

# Coupe le message d'aide « agent » que MLflow 3.x affiche à l'import.
os.environ.setdefault("MLFLOW_DISABLE_AGENT_HINT", "1")
