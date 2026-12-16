# Phase 9 : Gouvernance, sécurité et RGPD

| Champ | Valeur |
|---|---|
| Responsable | B (Btissam) |
| Appui | A (Hamza) : anonymisation dans Postgres, comptes, DELETE et VACUUM Delta |
| Branche(s) | `feat/b-phase9-gouvernance` |
| Créneau prévu | S5 (16 déc.), commencé le 15 déc. (voir [planning.md](../planning.md)) |
| Statut | **Livrables écrits et testés ; démo d'effacement réussie sur les vraies tables (16/12)**. Reste : validation en réunion |

## 1. Objectif
Catalogue de métadonnées (version simplifiée), matrice des rôles et des accès, registre RGPD des traitements, démo d'effacement d'un client (profils de consommation).

## 2. Entrées et contrats consommés
| Contrat | Statut au démarrage | Remarque |
|---|---|---|
| C-03 Postgres CDC | Figé par B dans la PR #9 (en relecture) | Champs personnels de `client` et `contrat` ; schéma réel de A utilisé dans le test des rôles |
| C-04 Silver | À figer (phase 4 non commencée) | Silver décrite d'après H1, H4 et H5. Précisions demandées (formule du pseudonyme, liste d'effacement, chemins) |
| Bronze (phase 3 de A) | Code sur `feat/a-phase1-infrastructure`, pas encore dans `main` | Noms et colonnes des tables `bronze_*` repris de son code |

Aucune donnée simulée n'est utilisée : les tests portent sur des règles, des plans et des droits, ceux des rôles sur un Postgres avec des tables vides.

## 3. Livrables
- [x] `governance/catalogue/` : catalogue YAML de 28 tables, règles vérifiées par `python -m governance.catalogue`, page générée avec le lignage en Mermaid (D-008).
- [x] `governance/roles/` : matrice rôles × données × droits ; `postgres_roles.sql` (moindre privilège, droits par colonne, schéma `publication` pour Power BI). Le plan B n'a pas de workspace Fabric.
- [x] `governance/rgpd/registre.md` : traitements T-01 à T-05, avec la loi 09-08 (CNDP) et le RGPD comme référence.
- [x] `governance/rgpd/procedure_effacement.md` et `governance/rgpd/effacement.py` : plan, DELETE, VACUUM, vérification par time travel, liste d'effacement.
- [x] Démo d'effacement sur les vraies tables Bronze, Silver et Gold (16/12) ; `governance/rgpd/etat_client.py` compte les lignes du client avant et après.

## 4. Comment lancer
Depuis un clone vierge :
```bash
uv venv --python 3.11 .venv && uv pip install --python .venv/Scripts/python.exe -r governance/requirements.txt
.venv/Scripts/python.exe -m governance.catalogue --verifier          # code 0 : catalogue conforme
PSEUDONYME_SEL=test .venv/Scripts/python.exe -m governance.rgpd.effacement --client-id CLI-000123
.venv/Scripts/python.exe -m pytest governance/tests                  # Docker démarré pour le test des rôles
```
Exécution réelle de l'effacement (dans le conteneur Spark du Compose) : voir [procedure_effacement.md](../../governance/rgpd/procedure_effacement.md).

## 5. Tests
| Test | Commande | Résultat attendu | Résultat obtenu (date) |
|---|---|---|---|
| Règles du catalogue | `python -m governance.catalogue --verifier` | 0 violation ; chaque règle cassée volontairement est détectée | OK : 28 tables, 0 violation ; 6 règles testées (15/12) |
| Plan d'effacement | `pytest governance/tests/test_effacement.py` | 8 tables purgées (Bronze → Gold), relevés bornés à la période du compteur, injection SQL refusée | OK (15/12) |
| Rôles Postgres | `pytest governance/tests/test_roles_postgres.py` | droits conformes à la matrice dans un vrai Postgres 16 ; script rejouable | OK : 5 tests (15/12) |
| Suite complète | `pytest governance/tests` | tous verts | **29 passed** (15/12, Windows + Docker ; 26 avant l'alignement sur la PR #14 de A) |
| Depuis un clone vierge | `git clone`, venv neuf, `pip install -r governance/requirements.txt`, puis les commandes de la section 4 | catalogue conforme, plan affiché, tests verts | OK : 0 violation, 8 DELETE au plan, **26 passed** (15/12). Premier essai en échec : le schéma de A importe pandas, d'où l'inclusion de `ingestion/requirements.txt` |
| Effacement réel | pile de A, 4 semaines de données ; `etat_client`, anonymisation Postgres, ingestion Bronze, `effacement --executer --vacuum-heures 0`, puis `etat_client` | aucune ligne du client, y compris par time travel | **OK, code 0** (16/12), `CLI-000001` (compteur `CPT-000001`). Avant : 1 événement CDC client et 1 contrat (PII en clair), 2 779 relevés Bronze, 2 784 relevés Silver, 29 en quarantaine, 168 lignes de profil Gold. Après : **0 partout**, et 0 par time travel sur les 8 tables (les `FileNotFound` de Spark sont la preuve que les anciens fichiers sont purgés) ; le client et son compteur sont dans les deux listes |
| Le client ne revient pas | `lakehouse.silver.construire` sur une journée après l'effacement | 0 ligne du client | **0 ligne du client** (16/12). Mais code **2** : `silver_compteur` réécrit `CPT-000001` avec un `client_pseudo_id` nul (contrat purgé de Bronze), refusé par Great Expectations. Défaut corrigé par la PR #20 de A : **après sa fusion, Silver repasse au vert (code 0, 7 contrôles OK) et le client reste à 0 partout** (16/12) |

## 6. Décisions et contrats produits
- **D-008** : catalogue versionné en YAML et vérifié par des règles (plutôt que DataHub ou OpenMetadata, trop gourmands en RAM).
- **C-04** : précisions demandées à A (formule HMAC-SHA256 du pseudonyme, liste d'effacement appliquée par Silver, chemins `s3a://lake/<couche>/<table>`, colonnes de la quarantaine).
- Effacement à la source = **anonymisation** de la fiche, car les clés étrangères empêchent la suppression et l'historique des contrats peut devoir être conservé.
- **Seuil k = 3** compteurs pour publier un segment poste × type de client.

## 7. Ce que chacun doit savoir expliquer à l'oral
**Le responsable :**
- Bases légales, finalités, durées de conservation : le registre, et pourquoi une courbe de charge de 15 min est une donnée personnelle.
- Pseudonymisation (HMAC salé, réversible pour qui détient le sel et le `client_id`) et anonymisation (agrégats par poste avec seuil k).
- Droit à l'effacement avec Delta : un DELETE seul ne suffit pas, le time travel relit l'ancienne version ; il faut un VACUUM. Et le rejeu Kappa ferait réapparaître le client, d'où la liste d'effacement.
- Moindre privilège : rôles de groupe, droits par colonne, Power BI limité au schéma `publication`.

**L'autre membre (niveau « comprendre et résumer ») :**
- A : DELETE et VACUUM Delta en pratique, et l'anonymisation de la fiche dans Postgres.

## 8. Définition de « terminé »
- [x] La phase tourne depuis un clone vierge (commandes de la section 4)
- [ ] Les tests de la section 5 passent, et leur résultat est consigné (reste l'effacement réel)
- [x] Le présent document est à jour
- [x] Les contrats sont consignés dans `docs/decisions.md`
- [ ] La PR est relue et approuvée par l'autre membre
- [ ] La phase est validée par le binôme en réunion (date : )

## 9. Journal
| Date | Événement, problème ou décision |
|---|---|
| 2026-12-15 | Constats : la Bronze CDC garde les PII en clair ; le topic `releve` a une rétention illimitée (un rejeu ferait réapparaître un client effacé) ; `contrat` et `compteur` référencent `client` sans cascade (suppression impossible, d'où l'anonymisation). |
| 2026-12-15 | Catalogue, rôles, registre et procédure écrits ; 26 tests verts, dont les rôles dans un vrai Postgres 16. |
| 2026-12-16 | Démo d'effacement réussie sur les vraies tables de A (4 semaines, 400 compteurs) : 8 tables purgées et vérifiées par time travel en une dizaine de minutes (le VACUUM réécrit les tables). Le recalcul de Silver confirme le défaut que corrige la PR #20 de A (compteur sans client dans `silver_compteur`). |
| 2026-12-15 | Alignement sur la Silver fusionnée (PR #11 : quarantaine, `silver_intervention`) et sur le filtre d'effacement de A (PR #14) : le script inscrit le client et ses compteurs (`silver_effacement_compteur`) **avant** de supprimer, sinon Silver perdrait le lien compteur → client une fois `bronze_cdc_contrat` purgée ; jour de résiliation inclus, comme Silver ; 29 tests verts. Constat : les topics CDC ont une rétention illimitée, les PII y restent (point ouvert avec A). |
