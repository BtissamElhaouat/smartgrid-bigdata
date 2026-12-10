-- gold_fact_charge_poste_horaire : grain poste × heure.
-- Charge du poste à un pas = somme des puissances de TOUS ses compteurs à ce pas.
-- Taux de charge = charge / capacité (ratio non additif : jamais sommé ni moyenné ensuite).
WITH poste_pas AS (
    SELECT e.poste_id, e.heure_ts, e.mesure_ts,
           SUM(e.puissance_kw) AS charge_kw,
           SUM(e.energie_kwh)  AS energie_kwh
    FROM gold_tmp_releve_enrichi e
    GROUP BY e.poste_id, e.heure_ts, e.mesure_ts
),
poste_heure AS (
    SELECT pp.poste_id, pp.heure_ts, p.capacite_kw,
           SUM(pp.energie_kwh)  AS energie_kwh,
           MAX(pp.charge_kw)    AS charge_max_kw,
           SUM(CASE WHEN 100.0 * pp.charge_kw / p.capacite_kw >= ${seuil_surcharge_pct}
                    THEN ${pas_min} ELSE 0 END) AS duree_surcharge_min
    FROM poste_pas pp
    JOIN gold_dim_poste p ON pp.poste_id = p.poste_id
    GROUP BY pp.poste_id, pp.heure_ts, p.capacite_kw
)
SELECT
    h.poste_id,
    h.heure_ts,
    t.date,
    ROUND(h.energie_kwh, 4)                                     AS energie_kwh,
    ROUND(h.charge_max_kw, 3)                                   AS charge_max_kw,
    ROUND(h.energie_kwh / 1.0, 3)                               AS charge_moy_kw,
    h.capacite_kw,
    ROUND(100.0 * h.charge_max_kw / h.capacite_kw, 2)           AS taux_charge_max_pct,
    ROUND(100.0 * h.energie_kwh / h.capacite_kw, 2)             AS taux_charge_moy_pct,
    100.0 * h.charge_max_kw / h.capacite_kw >= ${seuil_surcharge_pct} AS est_surcharge,
    100.0 * h.charge_max_kw / h.capacite_kw >= ${seuil_alerte_pct}    AS est_alerte,
    h.duree_surcharge_min
FROM poste_heure h
JOIN gold_dim_temps t ON h.heure_ts = t.heure_ts
