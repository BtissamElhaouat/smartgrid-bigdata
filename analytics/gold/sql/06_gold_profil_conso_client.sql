-- gold_profil_conso_client : profil de consommation, grain client × jour de semaine × heure locale.
-- Seule table Gold de niveau client, indexée par l'identifiant PSEUDONYMISÉ :
-- c'est la cible de la démo d'effacement RGPD (phase 9).
WITH client_pas AS (
    SELECT client_pseudo_id, type_client, heure_ts, mesure_ts,
           SUM(puissance_kw) AS puissance_kw, SUM(energie_kwh) AS energie_kwh
    FROM gold_tmp_releve_enrichi
    GROUP BY client_pseudo_id, type_client, heure_ts, mesure_ts
),
client_heure AS (
    SELECT client_pseudo_id, type_client, heure_ts,
           SUM(energie_kwh) AS energie_kwh, MAX(puissance_kw) AS puissance_max_kw
    FROM client_pas
    GROUP BY client_pseudo_id, type_client, heure_ts
)
SELECT
    c.client_pseudo_id,
    c.type_client,
    t.jour_semaine,
    t.heure,
    ROUND(AVG(c.energie_kwh), 4)       AS conso_moy_kwh,
    ROUND(MAX(c.puissance_max_kw), 3)  AS puissance_max_kw,
    COUNT(*)                           AS nb_heures_observees
FROM client_heure c
JOIN gold_dim_temps t ON c.heure_ts = t.heure_ts
GROUP BY c.client_pseudo_id, c.type_client, t.jour_semaine, t.heure
