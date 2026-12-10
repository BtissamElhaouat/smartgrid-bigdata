-- gold_dim_temps : une ligne par heure UTC couverte par les relevés.
-- Les attributs calendaires sont calculés en heure LOCALE (${fuseau}).
WITH bornes AS (
    SELECT min(heure_ts) AS t0, max(heure_ts) AS t1
    FROM gold_tmp_releve_enrichi
),
heures AS (
    SELECT explode(sequence(t0, t1, INTERVAL 1 HOUR)) AS heure_ts
    FROM bornes
    WHERE t0 IS NOT NULL
),
locales AS (
    SELECT heure_ts, from_utc_timestamp(heure_ts, '${fuseau}') AS heure_locale
    FROM heures
)
SELECT
    heure_ts,
    heure_locale,
    CAST(heure_locale AS DATE)                                   AS date,
    hour(heure_locale)                                           AS heure,
    CASE
        WHEN hour(heure_locale) >= ${pointe_debut} AND hour(heure_locale) < ${pointe_fin} THEN 'pointe'
        WHEN hour(heure_locale) >= ${pleine_debut} AND hour(heure_locale) < ${pleine_fin} THEN 'pleine'
        ELSE 'creuse'
    END                                                          AS tranche_horaire,
    weekday(heure_locale) + 1                                    AS jour_semaine,   -- 1 = lundi
    weekday(heure_locale) >= 5                                   AS est_weekend,    -- samedi, dimanche
    date_format(heure_locale, 'MM-dd') IN (${feries})            AS est_ferie,      -- fériés civils fixes
    month(heure_locale)                                          AS mois,
    CASE
        WHEN month(heure_locale) IN (12, 1, 2) THEN 'hiver'
        WHEN month(heure_locale) IN (3, 4, 5)  THEN 'printemps'
        WHEN month(heure_locale) IN (6, 7, 8)  THEN 'ete'
        ELSE 'automne'
    END                                                          AS saison
FROM locales
