# Environnement Linux TEMPORAIRE de B (phases 5 et 6), en attendant le service Spark du
# Compose de A (contrat C-01). Sous Windows, Spark ne peut pas écrire de fichiers (Delta,
# modèle MLflow) sans winutils.exe : ce conteneur le permet.
#
#   docker build -t smartgrid-b-dev -f ml/docker/Dockerfile ml
#   docker run --rm -v "<dépôt>:/work" smartgrid-b-dev python -m ml.pipeline --source mock
FROM python:3.11-slim-bookworm

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless tzdata \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

ENV PYTHONUNBUFFERED=1 \
    PYTHONIOENCODING=utf-8 \
    MLFLOW_DISABLE_AGENT_HINT=1 \
    ML_DOSSIER_MLRUNS=/work/mlruns/linux
WORKDIR /work
