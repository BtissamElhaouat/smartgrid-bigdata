# analytics/ : couche Gold et cube Spark SQL

**Propriétaire :** B (Btissam). Phase 5 : voir [docs/phases/phase_05_gold_cube.md](../docs/phases/phase_05_gold_cube.md).

Ce dossier construira les tables `gold_dim_*`, `gold_fact_*`, `gold_profil_conso_client` et le cube `gold_cube_charge` (axes poste × secteur × tranche horaire × type de client) à partir des tables `silver_*`.

Organisation prévue :
- `mocks/` : petits jeux de test conformes aux contrats C-02, C-03 et C-04 (`docs/decisions.md`), pour développer sans attendre Silver.
- `gold/` : jobs ou notebooks de construction des dimensions et des faits.
- `cube/` : requêtes Spark SQL du cube (`CUBE`, `GROUPING SETS`) et requêtes types.
- `tests/` : tests pytest sur Spark `local[2]`.

Schéma de référence : brouillon **P-01** dans [docs/decisions.md](../docs/decisions.md).
