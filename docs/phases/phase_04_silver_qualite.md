# Phase 4 : Silver et qualité

> Prérempli à partir de [phase_template.md](../phase_template.md) pendant la phase 0. Le responsable de la phase le complète et le tient à jour.

| Champ | Valeur |
|---|---|
| Responsable | A (Hamza) |
| Appui | B (Btissam) |
| Branche(s) | `feat/a-phase4-silver` |
| Créneau prévu | S3 (13 déc.) (voir [planning.md](../planning.md)) |
| Statut | En relecture |

## 1. Objectif
Produire des tables `silver_*` fiables : traitement des manquants, doublons, index négatifs et relevés en retard ; contrôles Great Expectations ; quarantaine ; pseudonymisation des clients.

## 2. Entrées et contrats consommés
| Contrat | Statut au démarrage | Remarque (mocks ?) |
|---|---|---|
| C-02 Événements | Proposé (pas encore figé) | travail sur le brouillon de A ; à figer avec B |
| C-03 Postgres CDC | Proposé (pas encore figé) | idem |
| Bronze (phase 3) | PR #8 en relecture | les tables `bronze_*` sont l'entrée de Silver |

## 3. Livrables
- [x] Tables `silver_releve`, `silver_compteur`, `silver_client`, `silver_poste`, `silver_intervention` et `silver_quarantaine_releve`
- [x] Suites Great Expectations (une par table) et Data Docs (`data/qualite/gx/uncommitted/data_docs/local_site/index.html`)
- [x] Pseudonymisation (`client_pseudo_id`, HMAC-SHA256) et contrôle « aucun identifiant direct »
- [ ] Contrat **C-04** figé (proposé le 15/12, à valider par B)

## 4. Comment lancer
Depuis un clone vierge :
Pile `base` et `lac` démarrée, Bronze rempli (voir la phase 3), puis :
```powershell
docker compose --profile lac exec spark python -m lakehouse.silver.construire --date-debut 2026-11-30 --date-fin 2026-12-01
```
Sans date : mode `incremental` (3 derniers jours de Bronze) ; `--mode replay` retraite tout l'historique. Codes de retour : 0 succès, 1 erreur technique, 2 contrôle qualité en échec. Les Data Docs s'ouvrent depuis `data/qualite/`.

## 5. Tests
| Test | Commande | Résultat attendu | Résultat obtenu (date) |
|---|---|---|---|
| Silver sur Bronze réel | commande ci-dessus (30/11, 400 compteurs) | 38 400 pas attendus, anomalies écartées | OK : 38 397 lignes, 306 en quarantaine, 418 imputés (15/12) |
| Détection des anomalies | comparaison avec la vérité du générateur (`data/verite`) | anomalies écartées, aucun relevé normal écarté | OK : 192/192 doublons, 77/77 index incohérents, 37/38 pics ; 0 faux positif (15/12) |
| Rejeu | même fenêtre lancée deux fois | résultats identiques | OK : 38 397 lignes et 306 rejets les deux fois (15/12) |
| Suites GE | exécutées par la commande ci-dessus | cinq suites, taux de rejet et identifiants directs au vert | OK : 7 contrôles réussis (15/12) |
| Pseudonymisation | recherche d'identifiants directs en Silver (noms de colonnes et valeurs) | aucun | OK (15/12) |
| Clone vierge | clone, pile neuve, phases 2 et 3, puis Silver sur le 30/11 | cinq suites au vert, 7 contrôles | OK : 38 395 lignes, 306 en quarantaine, code 0 ; 53 + 40 tests réussis (15/12) |
| Effacement | client inscrit dans `silver_effacement_client`, Silver recalculé deux fois, puis liste vidée | client, compteurs et relevés absents, y compris au rejeu ; retour à la normale liste vidée | OK : 96 relevés du compteur avant, 0 après et au rejeu, 96 liste vidée (15/12) |
| Tests (Spark) | `docker compose --profile lac exec spark python -m pytest lakehouse/tests` | tout réussi | 50 réussis (15/12) |

## 6. Décisions et contrats produits
C-04 (proposé). Voir [decisions.md](../decisions.md).

Choix de conception :
- **Les relevés écartés ne disparaissent pas** : chacun est en quarantaine avec son motif. Les règles sont des fonctions Spark (`lakehouse/silver/releves.py`) ; Great Expectations vérifie ensuite que **ce qui reste** respecte le contrat, et un échec donne le code de retour 2 pour Airflow.
- **Le `pic` se détecte par les index** : un vrai pic de consommation fait monter l'index et la puissance ensemble ; un pic injecté ne change que la puissance. On compare la puissance à l'énergie du pas déduite des index.
- **Imputation courte** (4 pas au plus) par interpolation, marquée `est_impute`. Les relevés en quarantaine deviennent des trous et sont comblés de la même façon.
- **Fenêtre réécrite** (`replaceWhere`) : idempotent, et un relevé tardif remplace la valeur imputée au prochain calcul de sa fenêtre.
- **Pseudonymisation par HMAC** : on peut retrouver un client dont on connaît l'identifiant (effacement RGPD), mais on ne peut pas remonter du pseudonyme à la personne sans le sel. Ce n'est pas de l'anonymisation. Les données personnelles restent dans Bronze, que la phase 9 devra traiter.

## 7. Ce que chacun doit savoir expliquer à l'oral
**Le responsable :**
- Règles de nettoyage et relevés en retard
- Great Expectations et quarantaine
- Technique de pseudonymisation

**L'autre membre (niveau « comprendre et résumer ») :**
- La différence entre pseudonymisation et anonymisation
- Où vont les lignes rejetées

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
| 2026-12-15 | Phase 4 écrite sur les brouillons C-02, C-03 et sur Bronze (PR #8, non fusionnée). |
| 2026-12-15 | Filtre d'effacement ajouté après la demande de B (phase 9) : sans lui, un rejeu faisait réapparaître un client effacé. |
| 2026-12-15 | Un fichier `.whl` de Great Expectations a été commité par erreur dans la PR #11 (chemin de mon PC dans son nom) : retiré par cette PR ; il reste dans l'historique git. |
| 2026-12-15 | Image Spark : le téléchargement de pyspark a échoué plusieurs fois (réseau) ; l'essai depuis un clone vierge a utilisé l'image locale complétée avec Great Expectations. La construction complète du Dockerfile n'a donc pas été revérifiée. |
| 2026-12-15 | Great Expectations 1.25 ajouté à l'image Spark, dans une couche séparée pour garder le cache. |
