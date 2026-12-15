# Airflow 2.10.5 avec le client Docker : les taches lancent les jobs Spark par `docker exec`
# dans le conteneur `spark` (C-05). Le socket Docker est monte par le Compose.
FROM apache/airflow:2.10.5-python3.11
COPY --from=docker:27.5.1-cli /usr/local/bin/docker /usr/local/bin/docker
