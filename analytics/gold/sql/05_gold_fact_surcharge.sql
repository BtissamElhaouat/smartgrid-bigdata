-- gold_fact_surcharge : une ligne par épisode de surcharge (pas consécutifs au-dessus du seuil).
-- Technique « îlots et trous » : pour des pas consécutifs, (numéro du pas − rang) est constant.
-- Un pas manquant coupe l'épisode ; un épisode à cheval sur la fenêtre de calcul est tronqué.
WITH poste_pas AS (
    SELECT e.poste_id, e.mesure_ts, SUM(e.puissance_kw) AS charge_kw
    FROM gold_tmp_releve_enrichi e
    GROUP BY e.poste_id, e.mesure_ts
),
en_surcharge AS (
    SELECT pp.poste_id, pp.mesure_ts, pp.charge_kw, p.capacite_kw,
           100.0 * pp.charge_kw / p.capacite_kw AS taux_pct,
           CAST(unix_timestamp(pp.mesure_ts) / ${pas_s} AS BIGINT)
             - ROW_NUMBER() OVER (PARTITION BY pp.poste_id ORDER BY pp.mesure_ts) AS ilot
    FROM poste_pas pp
    JOIN gold_dim_poste p ON pp.poste_id = p.poste_id
    WHERE 100.0 * pp.charge_kw / p.capacite_kw >= ${seuil_surcharge_pct}
),
episodes AS (
    SELECT poste_id,
           MIN(mesure_ts)                                              AS debut_ts,
           MAX(mesure_ts) + INTERVAL ${pas_min} MINUTES                AS fin_ts,
           COUNT(*) * ${pas_min}                                       AS duree_min,
           MAX(taux_pct)                                               AS taux_charge_pic_pct,
           SUM((charge_kw - capacite_kw * ${seuil_surcharge_pct} / 100.0) * ${pas_h}) AS energie_excedentaire_kwh
    FROM en_surcharge
    GROUP BY poste_id, ilot
)
SELECT
    concat(e.poste_id, '_', date_format(e.debut_ts, 'yyyyMMddHHmm')) AS surcharge_id,
    e.poste_id,
    e.debut_ts,
    e.fin_ts,
    t.date,                -- date locale du début
    t.tranche_horaire,     -- tranche horaire du début
    e.duree_min,
    ROUND(e.taux_charge_pic_pct, 2)        AS taux_charge_pic_pct,
    ROUND(e.energie_excedentaire_kwh, 4)   AS energie_excedentaire_kwh
FROM episodes e
JOIN gold_dim_temps t ON date_trunc('HOUR', e.debut_ts) = t.heure_ts
