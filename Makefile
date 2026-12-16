# Raccourcis (Linux, macOS ou make installé). Sous Windows, voir README.md.
PROFILS ?= --profile base
TOUS = --profile base --profile lac --profile ml --profile orchestration --profile supervision

env:
	python infra/preparer_env.py

up:
	docker compose $(PROFILS) up -d

ps:
	docker compose $(TOUS) ps

down:
	docker compose $(TOUS) down

connecteur:
	python -m ingestion.debezium.connecteur

bronze:
	docker compose --profile lac exec spark python -m lakehouse.bronze.ingerer --mode une-fois

verifier-bronze:
	docker compose --profile lac exec spark python -m lakehouse.bronze.verifier

silver:
	docker compose --profile lac exec spark python -m lakehouse.silver.construire --mode replay

rejeu:
	docker compose --profile lac exec spark python -m scripts.kappa_replay

e2e:
	bash scripts/e2e.sh

test:
	python -m pytest ingestion/tests infra/tests monitoring/tests lakehouse/tests/test_tables.py lakehouse/tests/test_metriques.py

test-spark:
	docker compose --profile lac exec spark python -m pytest lakehouse/tests -q

.PHONY: env up ps down connecteur bronze verifier-bronze silver rejeu e2e test test-spark
