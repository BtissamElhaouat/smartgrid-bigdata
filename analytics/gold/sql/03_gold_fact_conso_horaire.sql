-- gold_fact_conso_horaire : grain poste × type_client × heure.
-- puissance_max_kw = maximum, sur l'heure, de la somme SYNCHRONE (au même pas) des
-- puissances des compteurs du segment. On ne somme jamais des maximums.
WITH segment_pas AS (
    SELECT poste_id, type_client, heure_ts, mesure_ts,
           SUM(puissance_kw)                AS puissance_kw,
           SUM(energie_kwh)                 AS energie_kwh,
           COUNT(*)                         AS nb_releves,
           SUM(CAST(est_impute AS INT))     AS nb_releves_imputes
    FROM gold_tmp_releve_enrichi
    GROUP BY poste_id, type_client, heure_ts, mesure_ts
),
segment_heure AS (
    SELECT poste_id, type_client, heure_ts,
           SUM(energie_kwh)          AS energie_kwh,
           MAX(puissance_kw)         AS puissance_max_kw,
           SUM(nb_releves)           AS nb_releves,
           SUM(nb_releves_imputes)   AS nb_releves_imputes
    FROM segment_pas
    GROUP BY poste_id, type_client, heure_ts
),
actifs AS (
    SELECT poste_id, type_client, heure_ts, COUNT(DISTINCT compteur_id) AS nb_compteurs_actifs
    FROM gold_tmp_releve_enrichi
    GROUP BY poste_id, type_client, heure_ts
),
attendus AS (
    -- Compteurs en service à cette heure, qu'ils aient émis ou non (pour la complétude).
    SELECT t.heure_ts, c.poste_id, cl.type_client, COUNT(*) AS nb_compteurs_attendus
    FROM gold_dim_temps t
    JOIN silver_compteur c
      ON CAST(t.heure_ts AS DATE) >= c.date_mise_service
     AND (c.date_resiliation IS NULL OR CAST(t.heure_ts AS DATE) < c.date_resiliation)
    JOIN silver_client cl ON c.client_pseudo_id = cl.client_pseudo_id
    GROUP BY t.heure_ts, c.poste_id, cl.type_client
)
SELECT
    s.poste_id,
    s.type_client,
    s.heure_ts,
    t.date,
    ROUND(s.energie_kwh, 4)                                          AS energie_kwh,
    ROUND(s.puissance_max_kw, 3)                                     AS puissance_max_kw,
    ROUND(s.energie_kwh / 1.0, 3)                                    AS puissance_moy_kw,  -- kWh sur 1 h
    a.nb_compteurs_actifs,
    s.nb_releves,
    s.nb_releves_imputes,
    ROUND(100.0 * s.nb_releves / (e.nb_compteurs_attendus * ${pas_par_heure}), 2) AS taux_completude_pct
FROM segment_heure s
JOIN gold_dim_temps t ON s.heure_ts = t.heure_ts
JOIN actifs a
  ON s.poste_id = a.poste_id AND s.type_client = a.type_client AND s.heure_ts = a.heure_ts
LEFT JOIN attendus e
  ON s.poste_id = e.poste_id AND s.type_client = e.type_client AND s.heure_ts = e.heure_ts
