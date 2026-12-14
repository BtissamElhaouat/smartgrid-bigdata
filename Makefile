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

test:
	python -m pytest ingestion/tests infra/tests

.PHONY: env up ps down test
