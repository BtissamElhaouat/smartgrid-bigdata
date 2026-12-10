# orchestration/ : DAG Airflow et supervision

**Propriétaire :** B (Btissam). Phase 7 : voir [docs/phases/phase_07_orchestration.md](../docs/phases/phase_07_orchestration.md). Phase 10 (DAG de rejeu) : voir [docs/phases/phase_10_rejeu_kappa.md](../docs/phases/phase_10_rejeu_kappa.md).

Ce dossier contiendra :
- `dags/pipeline_bout_en_bout.py` : ingestion → qualité → Silver → Gold → features → scoring → contrôles de fraîcheur ;
- `dags/rejeu_kappa.py` : rejeu du journal et indicateurs de contrôle avant et après ;
- `plugins/supervision/` : publication des métriques du contrat **C-06** (Pushgateway) ;
- `tests/` : import des DAG et vérification de leur structure.

Le service Airflow est déclaré dans le `docker-compose.yml` de A (contrat **C-01**), qui monte `dags/` et `plugins/` dans le conteneur. Les jobs appelés sont décrits dans le contrat **C-05**.
