-- gold_cube_charge : cube analytique par jour (date locale).
-- Axes : secteur > poste (hiérarchie) × tranche_horaire × type_client.
--
-- GROUP BY date, ROLLUP(secteur, poste_id), CUBE(tranche_horaire, type_client) donne
-- 3 niveaux géographiques (tout, secteur, poste) × 4 combinaisons tranche/type = 12
-- ensembles par jour. Un CUBE complet en donnerait 16, dont 4 redondants (un poste
-- appartient à un seul secteur).
--
-- Règles d'agrégation des mesures (voir P-01) :
--   energie_kwh          SUM : additive.
--   puissance_max_kw     plus forte puissance horaire (somme synchrone) du périmètre :
--                        - type_client agrégé  -> charge max d'un POSTE (gold_fact_charge_poste_horaire) ;
--                        - type_client détaillé -> max d'un segment poste × type (gold_fact_conso_horaire).
--                        Au-dessus du poste, c'est le max des postes, pas la pointe simultanée du secteur.
--   taux_charge_max_pct  ratio non additif : MAX des taux horaires des postes du périmètre ;
--                        NULL quand type_client est détaillé (la capacité est celle du poste entier).
--   nb_heures_surcharge, nb_heures_alerte : SUM des heures-poste ; NULL si type_client détaillé.
--   nb_surcharges        nombre d'épisodes commencés dans la cellule ; NULL si type_client détaillé.
WITH conso AS (
    SELECT t.date, p.secteur, f.poste_id, t.tranche_horaire, f.type_client,
           f.energie_kwh, f.puissance_max_kw
    FROM gold_fact_conso_horaire f
    JOIN gold_dim_poste p ON f.poste_id = p.poste_id
    JOIN gold_dim_temps t ON f.heure_ts = t.heure_ts
),
cube_conso AS (
    SELECT date, secteur, poste_id, tranche_horaire, type_client,
           GROUPING(secteur)         AS g_secteur,
           GROUPING(poste_id)        AS g_poste,
           GROUPING(tranche_horaire) AS g_tranche,
           GROUPING(type_client)     AS g_type,
           SUM(energie_kwh)          AS energie_kwh,
           MAX(puissance_max_kw)     AS puissance_max_segment_kw
    FROM conso
    GROUP BY date, ROLLUP(secteur, poste_id), CUBE(tranche_horaire, type_client)
),
charge AS (
    SELECT t.date, p.secteur, f.poste_id, t.tranche_horaire,
           f.charge_max_kw, f.taux_charge_max_pct, f.est_surcharge, f.est_alerte
    FROM gold_fact_charge_poste_horaire f
    JOIN gold_dim_poste p ON f.poste_id = p.poste_id
    JOIN gold_dim_temps t ON f.heure_ts = t.heure_ts
),
cube_charge AS (
    SELECT date, secteur, poste_id, tranche_horaire,
           GROUPING(secteur) AS g_secteur, GROUPING(poste_id) AS g_poste,
           GROUPING(tranche_horaire) AS g_tranche,
           MAX(charge_max_kw)                  AS charge_max_kw,
           MAX(taux_charge_max_pct)            AS taux_charge_max_pct,
           SUM(CAST(est_surcharge AS INT))     AS nb_heures_surcharge,
           SUM(CAST(est_alerte AS INT))        AS nb_heures_alerte
    FROM charge
    GROUP BY date, ROLLUP(secteur, poste_id), CUBE(tranche_horaire)
),
episodes AS (
    SELECT s.date, p.secteur, s.poste_id, s.tranche_horaire
    FROM gold_fact_surcharge s
    JOIN gold_dim_poste p ON s.poste_id = p.poste_id
),
cube_episodes AS (
    SELECT date, secteur, poste_id, tranche_horaire,
           GROUPING(secteur) AS g_secteur, GROUPING(poste_id) AS g_poste,
           GROUPING(tranche_horaire) AS g_tranche,
           COUNT(*) AS nb_surcharges
    FROM episodes
    GROUP BY date, ROLLUP(secteur, poste_id), CUBE(tranche_horaire)
)
SELECT
    c.date,
    c.secteur,
    c.poste_id,
    c.tranche_horaire,
    c.type_client,
    -- 4 bits, 1 = axe agrégé : secteur, poste, tranche, type (même convention que grouping_id()).
    c.g_secteur * 8 + c.g_poste * 4 + c.g_tranche * 2 + c.g_type          AS niveau_id,
    coalesce(nullif(concat_ws(' x ',
        CASE WHEN c.g_secteur = 0 THEN 'secteur' END,
        CASE WHEN c.g_poste = 0 THEN 'poste' END,
        CASE WHEN c.g_tranche = 0 THEN 'tranche' END,
        CASE WHEN c.g_type = 0 THEN 'type_client' END), ''), 'total')    AS niveau_agregation,
    ROUND(c.energie_kwh, 3)                                               AS energie_kwh,
    ROUND(CASE WHEN c.g_type = 1 THEN h.charge_max_kw
               ELSE c.puissance_max_segment_kw END, 3)                    AS puissance_max_kw,
    CASE WHEN c.g_type = 1 THEN ROUND(h.taux_charge_max_pct, 2) END       AS taux_charge_max_pct,
    CASE WHEN c.g_type = 1 THEN coalesce(h.nb_heures_surcharge, 0) END    AS nb_heures_surcharge,
    CASE WHEN c.g_type = 1 THEN coalesce(h.nb_heures_alerte, 0) END       AS nb_heures_alerte,
    CASE WHEN c.g_type = 1 THEN coalesce(e.nb_surcharges, 0) END          AS nb_surcharges
FROM cube_conso c
LEFT JOIN cube_charge h
  ON c.g_type = 1
 AND c.date = h.date
 AND c.g_secteur = h.g_secteur AND c.g_poste = h.g_poste AND c.g_tranche = h.g_tranche
 AND c.secteur <=> h.secteur AND c.poste_id <=> h.poste_id AND c.tranche_horaire <=> h.tranche_horaire
LEFT JOIN cube_episodes e
  ON c.g_type = 1
 AND c.date = e.date
 AND c.g_secteur = e.g_secteur AND c.g_poste = e.g_poste AND c.g_tranche = e.g_tranche
 AND c.secteur <=> e.secteur AND c.poste_id <=> e.poste_id AND c.tranche_horaire <=> e.tranche_horaire
