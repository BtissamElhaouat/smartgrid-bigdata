-- gold_dim_poste : une ligne par poste.
-- capacite_kw = capacite_kva × facteur de puissance (hypothèse tant que C-03 n'est pas figé).
SELECT
    poste_id,
    poste_nom,
    secteur,
    capacite_kva,
    ROUND(capacite_kva * ${facteur_puissance}, 3) AS capacite_kw,
    latitude,
    longitude,
    date_mise_service
FROM silver_poste
