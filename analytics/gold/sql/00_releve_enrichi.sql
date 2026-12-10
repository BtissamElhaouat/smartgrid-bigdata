-- Vue intermédiaire (non persistée) : relevés Silver rattachés à leur poste et au type de client.
-- Grain : compteur × pas de mesure. mesure_ts (UTC) = début du pas.
-- Énergie du pas = puissance moyenne × durée du pas (hypothèse C-02, voir P-01).
SELECT
    r.compteur_id,
    r.mesure_ts,
    date_trunc('HOUR', r.mesure_ts)            AS heure_ts,
    r.puissance_kw,
    r.puissance_kw * ${pas_h}                  AS energie_kwh,
    r.est_impute,
    c.poste_id,
    c.client_pseudo_id,
    cl.type_client
FROM silver_releve r
JOIN silver_compteur c
  ON r.compteur_id = c.compteur_id
 AND CAST(r.mesure_ts AS DATE) >= c.date_mise_service
 AND (c.date_resiliation IS NULL OR CAST(r.mesure_ts AS DATE) < c.date_resiliation)
JOIN silver_client cl
  ON c.client_pseudo_id = cl.client_pseudo_id
WHERE r.mesure_ts >= TIMESTAMP '${date_debut}'
  AND r.mesure_ts <  TIMESTAMP '${date_fin}'
