# Phase 1 : Infrastructure

> Prérempli à partir de [phase_template.md](../phase_template.md) pendant la phase 0. Le responsable de la phase le complète et le tient à jour.

| Champ | Valeur |
|---|---|
| Responsable | A (Hamza) |
| Appui | B (Btissam) |
| Branche(s) | `feat/a-phase1-infrastructure` |
| Créneau prévu | S1 (10–11 déc.) (voir [planning.md](../planning.md)) |
| Statut | En relecture |

## 1. Objectif
Démarrer l'infrastructure locale (Docker Compose avec profils) et le workspace Fabric ; tester l'accès à l'essai Fabric (go/no-go le 11 déc. à 18 h).

## 2. Entrées et contrats consommés
| Contrat | Statut au démarrage | Remarque (mocks ?) |
|---|---|---|
| n/a | n/a |  |

## 3. Livrables
- [x] `docker-compose.yml` (profils)
- [x] `.env.example`
- [x] `Makefile`
- [x] `README.md` (démarrage)
- [x] Bascule plan B consignée (D-003, PR #4)
- [ ] Contrat **C-01** figé

## 4. Comment lancer
Depuis un clone vierge :
```bash
python infra/preparer_env.py          # crée .env avec des secrets locaux
docker compose --profile base up -d   # profils et détails : README.md
docker compose --profile base ps
```

## 5. Tests
| Test | Commande | Résultat attendu | Résultat obtenu (date) |
|---|---|---|---|
| Services démarrés | `docker compose ps` avec les 5 profils | services en marche, `healthy` quand un contrôle existe | OK (14/12) |
| Générateur en réel | `reference --postgres`, `muter`, `publier`, `direct --sink kafka` | tables chargées, messages dans Kafka | OK : 20 postes, 400 clients, 38 285 relevés publiés (14/12) |
| Chaîne Kafka, Delta, MLflow | `python -m infra.verifier_stack` dans Spark | trois contrôles OK | OK : 39 871 messages relus depuis Delta (14/12) |
| Supervision | cibles Prometheus, santé Grafana et Airflow | toutes en marche | OK (14/12) |
| Tests automatiques | `python -m pytest infra/tests` | tout réussi | 6 réussis (14/12) |
| Accès Fabric | `notebook de test dans le workspace` | écriture et lecture d'une table Delta | échec : Spark bloqué (D-003) |

## 6. Décisions et contrats produits
C-01 (proposé, à valider par B), D-003 (plan B). Voir [decisions.md](../decisions.md).

## 7. Ce que chacun doit savoir expliquer à l'oral
**Le responsable :**
- Choix des services et des profils Compose (RAM)
- Organisation du workspace Fabric
- Gestion des secrets (.env)

**L'autre membre (niveau « comprendre et résumer ») :**
- Comment démarrer la stack et quel profil sert à quoi
- Où vivent les secrets

## 8. Définition de « terminé »
- [ ] La phase tourne depuis un clone vierge (commandes de la section 4)
- [ ] Les tests de la section 5 passent, et leur résultat est consigné
- [ ] Le présent document est à jour
- [ ] Les contrats sont consignés dans `docs/decisions.md`
- [ ] La PR est relue et approuvée par l'autre membre
- [ ] La phase est validée par le binôme en réunion (date : )

## 9. Journal
| Date | Événement, problème ou décision |
|---|---|
| 2026-12-14 | Images officielles MinIO plus publiées : image Chainguard figée par empreinte. |
| 2026-12-14 | MLflow tué faute de mémoire avec 4 processus : 1 processus, limite 1,5 Go. |
| 2026-12-14 | Docker Desktop dispose d'environ 10 Go sur ce PC : lancer seulement les profils utiles. |
| 2026-12-16 | Prévision et effacement en échec (`JAVA_GATEWAY_EXITED`) quand Maven est injoignable : delta-spark résout son paquet par Ivy au démarrage. Cache Ivy rempli à la construction de l'image Spark (reconstruire : `docker compose --profile lac build spark`). |
