# Registre des risques

Échelles : probabilité et impact de 1 (faible) à 3 (fort) ; criticité = probabilité × impact.
Revu à chaque point quotidien.

| ID | Risque | P | I | Crit. | Parade | Déclencheur | Porteur | Statut |
|---|---|---|---|---|---|---|---|---|
| R-00 | **Délai très court** : 11 jours au lieu de 8 semaines | 3 | 3 | 9 | Calendrier compressé ; travail en parallèle sur mocks ; leviers de réduction du périmètre (planning.md) ; point quotidien | Un jalon de créneau manqué | A et B | Ouvert |
| R-01 | Accès Fabric indisponible ou essai expiré | 2 | 3 | 6 | Test le 10 ou le 11 ; go/no-go le 11 déc. à 18 h ; plan B local (MinIO, Delta, Spark, MLflow, Superset) | Essai non activable, quota ou région bloquée | A | **Réalisé le 10/12** : Spark bloqué (AADSTS500014) → plan B local (D-003) |
| R-02 | Charge élevée à deux au lieu de trois | 3 | 2 | 6 | Marge en S8 ; catalogue simplifié avec l'accord de l'encadrant | Retard cumulé de plus d'une demi-journée | A et B | Ouvert |
| R-03 | RAM insuffisante sur les laptops | 2 | 2 | 4 | Profils Compose ; catalogue lancé seulement pour la démo gouvernance ; Spark `local[2]` avec 2g ; démo sur le PC le plus puissant | OOM, swap, conteneurs tués | A | Ouvert |
| R-04 | Données simulées peu réalistes (courbes, pics, anomalies) | 2 | 3 | 6 | Profils types définis ensemble (résidentiel, commercial, industriel) et courbes validées avant la phase 3 ; quelques postes volontairement proches de leur capacité | Aucune surcharge dans les données, donc pas de rappel mesurable | A (appui B) | Ouvert |
| R-05 | Blocage entre rôles faute de contrat clair | 2 | 3 | 6 | Contrats figés par écrit aux dates de decisions.md ; mocks conformes aux brouillons | Contrat non figé à son échéance | A et B | Ouvert |
| R-06 | Un membre ne maîtrise pas la partie de l'autre | 2 | 2 | 4 | Chaque document de phase liste ce que chacun doit savoir expliquer ; répétition croisée | Question d'oral sans réponse lors de la répétition | A et B | Ouvert |
| R-07 | Pont Kafka → Eventstream instable ou complexe | 2 | 3 | 6 | Prototype dès la phase 1 ; repli sur le plan B pour l'ingestion seule | Le prototype échoue le 12 | A | Ouvert |
| R-08 | Classes déséquilibrées (peu d'heures en surcharge) : rappel peu fiable | 2 | 2 | 4 | Seuil paramétrable ; réglage du seuil de décision ; métriques par classe ; voir aussi R-04 | Moins de 1 % d'heures en surcharge | B | Ouvert |
| R-09 | Fuite de données personnelles (dans git, les logs ou Gold) | 1 | 3 | 3 | Données fictives ; `.env` ignoré ; pseudonymisation en Silver ; aucun identifiant direct en Gold ; relecture des PR | Identifiant direct trouvé hors de Bronze ou de Postgres | A et B | Ouvert |
| R-10 | Effacement RGPD incomplet (copies, time travel Delta) | 2 | 2 | 4 | Procédure : DELETE sur toutes les tables concernées, puis VACUUM avec une rétention réduite pour la démo ; vérification par requête de contrôle | Une ligne du client est encore lisible par time travel | B (A pour DELETE et VACUUM) | Ouvert |
| R-11 | tzdata trop ancienne sur Fabric ou sur un poste : le Maroc est en UTC+0 depuis le 20/09/2026, et une JVM sans tzdata ≥ 2026c décale d'une heure les heures locales et les tranches horaires | 2 | 2 | 4 | Fuseau `Africa/Casablanca` (jamais de décalage fixe) ; test `test_jvm_connait_le_maroc_en_utc0` ; avertissement dans `analytics.build` ; script `analytics.verifier_fuseau` à lancer dans l'image Spark du Compose | Avertissement « tzdata antérieure à 2026c » | B | Ouvert |
