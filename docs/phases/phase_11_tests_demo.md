# Phase 11 : Tests, démo de bout en bout et README

> Prérempli à partir de [phase_template.md](../phase_template.md) pendant la phase 0. Le responsable de la phase le complète et le tient à jour.

| Champ | Valeur |
|---|---|
| Responsable | Tous |
| Appui | Tests : chacun les siens ; démo et README : A |
| Branche(s) | `feat/a-phase11-e2e, feat/b-phase11-tests` |
| Créneau prévu | S6 (17 déc.) (voir [planning.md](../planning.md)) |
| Statut | En relecture (partie A) |

## 1. Objectif
Fiabiliser la démo : tests de chaque périmètre, script de bout en bout, démo répétée depuis un clone vierge.

## 2. Entrées et contrats consommés
| Contrat | Statut au démarrage | Remarque (mocks ?) |
|---|---|---|
| Tous | à vérifier au démarrage |  |

## 3. Livrables
- [x] `scripts/e2e.sh` (A) : parcours complet sur une pile neuve ; `--demo` en fait le script de démonstration (commentaires et pause avant chaque étape)
- [x] `scripts/gold_depuis_silver.py` et `scripts/verifier_e2e.py` (A) : la Gold de B lit les vraies tables Silver ; contrôles de fin de parcours
- [ ] Tests B : `analytics/tests`, `ml/tests`, `orchestration/tests`, `governance/` (vérification de l'effacement)
- [x] README : « Tout essayer d'un coup » (A)

## 4. Comment lancer
Depuis un clone vierge :
Pile de développement arrêtée (`docker compose down`), Docker Desktop démarré, depuis Git Bash :
```bash
bash scripts/e2e.sh            # pile neuve, supprimée à la fin
bash scripts/e2e.sh --demo     # soutenance : une pause et une explication avant chaque étape
bash scripts/e2e.sh --garder   # garde la pile ; la supprimer ensuite : docker compose -p smartgride2e --profile base --profile lac --profile ml down -v
```
Options : `--jours N` (jours publiés, 14 par défaut ; la prévision en exige 12). Code de retour 0 si tout réussit, 1 sinon. Empêcher la mise en veille du PC pendant le parcours.

## 5. Tests
| Test | Commande | Résultat attendu | Résultat obtenu (date) |
|---|---|---|---|
| E2E sur pile et volumes neufs | `bash scripts/e2e.sh --garder` | toutes les étapes `[OK]` | OK (15/12) : 535 990 relevés, 537 596 lignes Silver et 4 285 en quarantaine (0,79 %), 1 440 prévisions (20 postes, 24 h), rejeu identique, client effacé absent |
| Durée | idem | environ 25 min | 22 min au premier essai ; le second a duré 87 min parce que le PC s'est mis en veille 65 min pendant l'effacement |
| E2E depuis un clone vierge | `scripts/e2e.sh` | succès | **pas encore fait** : essais lancés depuis mon dossier (images, `.venv` déjà présents) |
| Mode `--demo` | `bash scripts/e2e.sh --demo` | pauses et commentaires | **pas encore essayé** |

## 6. Décisions et contrats produits
Voir [decisions.md](../decisions.md). Trouvé en assemblant les deux moitiés :
- `analytics.build --source silver` lit des tables du catalogue, alors que Silver est en Delta sur MinIO : `scripts/gold_depuis_silver.py` les enregistre comme vues puis appelle le code de B, sans le modifier. Le DAG de B peut utiliser le même module.
- La prévision exige au moins 12 jours de Gold (7 de retards, 2 de validation, 3 de test) : le parcours publie 14 jours.
- L'effacement doit inscrire le client et ses compteurs avant de supprimer (correctif de B, PR #17 et #18), sinon le lien compteur-client est perdu et les relevés reviennent au rejeu.

## 7. Ce que chacun doit savoir expliquer à l'oral
**Le responsable :**
- Chacun : la stratégie de test de son périmètre

**L'autre membre (niveau « comprendre et résumer ») :**
- Déroulé de la démo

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
| 2026-12-15 | Premier essai de bout en bout : prévision en échec (10 jours, il en faut 12) et lien compteur-client non mémorisé (script d'effacement pas encore à jour). Second essai après correctifs : tout réussi. |
