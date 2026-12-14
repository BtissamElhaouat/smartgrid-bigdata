# Environnement Linux TEMPORAIRE de B (phases 5 et 6), en attendant le service Spark du
# Compose de A (contrat C-01). Sous Windows, Spark ne peut pas écrire de fichiers (Delta,
# modèle MLflow) sans winutils.exe : ce conteneur le permet.
#
#   docker build -t smartgrid-b-dev -f ml/docker/Dockerfile ml
#   docker run --rm -v "<dépôt>:/work" smartgrid-b-dev python -m ml.pipeline --source mock
#
# Connexion lente : pyspark pèse 317 Mo. Si une wheel pyspark-3.5.3-py2.py3-none-any.whl
# existe déjà en local (cache uv ou pip), on la fournit sans la retélécharger :
#   docker build --build-context wheels=<dossier des wheels> -t smartgrid-b-dev -f ml/docker/Dockerfile ml

# Par défaut, aucune wheel locale : ce stage vide est remplacé par --build-context wheels=...
FROM scratch AS wheels

FROM python:3.11-slim-bookworm

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless tzdata \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt /tmp/requirements.txt
# Délai et tentatives généreux, cache pip conservé entre deux builds. Une wheel construite
# sous Windows perd le bit d'exécution des scripts de Spark : on le rétablit.
RUN --mount=type=cache,target=/root/.cache/pip \
    --mount=type=bind,from=wheels,target=/wheels \
    pip install --default-timeout=120 --retries 10 --find-links /wheels -r /tmp/requirements.txt \
    && chmod +x /usr/local/lib/python3.11/site-packages/pyspark/bin/*

ENV PYTHONUNBUFFERED=1 \
    PYTHONIOENCODING=utf-8 \
    MLFLOW_DISABLE_AGENT_HINT=1 \
    GIT_PYTHON_REFRESH=quiet \
    ML_DOSSIER_MLRUNS=/work/mlruns/linux
WORKDIR /work
