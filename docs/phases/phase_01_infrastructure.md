# Phase 1 : Infrastructure

> Prérempli à partir de [phase_template.md](../phase_template.md) pendant la phase 0. Le responsable de la phase le complète et le tient à jour.

| Champ | Valeur |
|---|---|
| Responsable | A (Hamza) |
| Appui | B (Btissam) |
| Branche(s) | `feat/a-phase1-infrastructure` |
| Créneau prévu | S1 (10–11 déc.) (voir [planning.md](../planning.md)) |
| Statut | À faire |

## 1. Objectif
Démarrer l'infrastructure locale (Docker Compose avec profils) et le workspace Fabric ; tester l'accès à l'essai Fabric (go/no-go le 11 déc. à 18 h).

## 2. Entrées et contrats consommés
| Contrat | Statut au démarrage | Remarque (mocks ?) |
|---|---|---|
| n/a | n/a |  |

## 3. Livrables
- [ ] `docker-compose.yml` (profils)
- [ ] `.env.example`
- [ ] `Makefile`
- [ ] `README.md` (démarrage)
- [ ] Workspace et Lakehouse Fabric créés, ou bascule plan B consignée (D-003)
- [ ] Contrat **C-01** figé

## 4. Comment lancer
Depuis un clone vierge :
```bash
cp .env.example .env
make up            # à définir par A
docker compose ps
```

## 5. Tests
| Test | Commande | Résultat attendu | Résultat obtenu (date) |
|---|---|---|---|
| Services démarrés | `docker compose ps` | tous les services `healthy` |  |
| Accès Fabric | `notebook de test dans le workspace` | écriture et lecture d'une table Delta |  |

## 6. Décisions et contrats produits
C-01 (figé), D-003 (go/no-go Fabric). Voir [decisions.md](../decisions.md).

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
