# governance/ : catalogue, rôles, sécurité et RGPD

**Propriétaire :** B (Btissam). Phase 9 : voir [docs/phases/phase_09_gouvernance_rgpd.md](../docs/phases/phase_09_gouvernance_rgpd.md). A anonymise la fiche dans Postgres, crée les comptes et applique les droits.

Toutes les données personnelles du projet sont **fictives**.

| Élément | Fichier | Rôle |
|---|---|---|
| Catalogue | [catalogue/catalogue.yaml](catalogue/catalogue.yaml) → [catalogue/catalogue.md](catalogue/catalogue.md) | 26 tables, de la source à `ml_results` : propriétaire, contrat, lignage, sensibilité de chaque colonne, traitement RGPD, règle d'effacement |
| Règles du catalogue | `python -m governance.catalogue` | Vérifie les règles (pas de PII après la Bronze, pseudonymes nommés `*_pseudo_id`, lignage complet, traitement et effacement déclarés) et régénère la page. Code 2 si une règle est violée |
| Rôles | [roles/matrice.md](roles/matrice.md), [roles/postgres_roles.sql](roles/postgres_roles.sql) | Matrice rôles × données, rôles Postgres selon le moindre privilège |
| Registre | [rgpd/registre.md](rgpd/registre.md) | Traitements T-01 à T-05 : finalités, bases légales, durées, mesures |
| Effacement | [rgpd/procedure_effacement.md](rgpd/procedure_effacement.md), `python -m governance.rgpd.effacement` | Plan déduit du catalogue, DELETE, VACUUM, vérification par time travel, liste d'effacement |

## Tester

```bash
pip install -r governance/requirements.txt
python -m governance.catalogue --verifier                                    # code 0
PSEUDONYME_SEL=test python -m governance.rgpd.effacement --client-id CLI-000123   # affiche le plan
pytest governance/tests        # 26 tests ; ceux des rôles lancent un Postgres 16 dans Docker
```
