-- Requêtes types sur gold_cube_charge (et les faits Gold).
-- Chaque requête est précédée de « -- nom: <identifiant> ». niveau_id : 4 bits
-- (1 = agrégé) dans l'ordre secteur, poste, tranche, type_client.

-- nom: top10_postes_pointe
-- Les 10 postes les plus chargés aux heures de pointe, sur toute la période.
SELECT secteur, poste_id,
       MAX(taux_charge_max_pct) AS taux_charge_max_pct,
       SUM(nb_heures_surcharge) AS nb_heures_surcharge,
       SUM(nb_surcharges)       AS nb_surcharges,
       ROUND(SUM(energie_kwh), 1) AS energie_kwh
FROM gold_cube_charge
WHERE niveau_agregation = 'secteur x poste x tranche' AND tranche_horaire = 'pointe'
GROUP BY secteur, poste_id
ORDER BY taux_charge_max_pct DESC
LIMIT 10;

-- nom: energie_secteur_type_client
-- Énergie consommée par secteur et type de client, avec la part dans le secteur.
SELECT secteur, type_client,
       ROUND(SUM(energie_kwh), 1) AS energie_kwh,
       ROUND(100 * SUM(energie_kwh) / SUM(SUM(energie_kwh)) OVER (PARTITION BY secteur), 1) AS part_secteur_pct
FROM gold_cube_charge
WHERE niveau_agregation = 'secteur x type_client'
GROUP BY secteur, type_client
ORDER BY secteur, energie_kwh DESC;

-- nom: surcharges_par_tranche
-- Heures de surcharge et d'alerte par tranche horaire, tous postes confondus.
SELECT tranche_horaire,
       SUM(nb_heures_surcharge) AS nb_heures_surcharge,
       SUM(nb_heures_alerte)    AS nb_heures_alerte,
       SUM(nb_surcharges)       AS nb_surcharges
FROM gold_cube_charge
WHERE niveau_agregation = 'tranche'
GROUP BY tranche_horaire
ORDER BY nb_heures_surcharge DESC;

-- nom: evolution_journaliere
-- Évolution quotidienne du réseau : énergie, poste le plus chargé, surcharges.
SELECT date,
       energie_kwh,
       puissance_max_kw     AS charge_max_poste_kw,
       taux_charge_max_pct,
       nb_heures_surcharge,
       nb_surcharges
FROM gold_cube_charge
WHERE niveau_agregation = 'total'
ORDER BY date;

-- nom: episodes_surcharge
-- Détail des épisodes de surcharge, du plus long au plus court.
SELECT s.poste_id, p.poste_nom, p.secteur, s.debut_ts, s.fin_ts, s.duree_min,
       s.taux_charge_pic_pct, s.energie_excedentaire_kwh
FROM gold_fact_surcharge s
JOIN gold_dim_poste p ON s.poste_id = p.poste_id
ORDER BY s.duree_min DESC, s.taux_charge_pic_pct DESC;
