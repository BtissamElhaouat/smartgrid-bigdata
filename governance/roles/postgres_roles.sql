-- Rôles Postgres du projet smartgrid : moindre privilège (phase 9, propriétaire : B).
--
-- Rôles de GROUPE (NOLOGIN) : ils portent les droits. Les comptes de connexion sont créés
-- par A à partir de .env (aucun mot de passe ici) et reçoivent un de ces rôles :
--     CREATE ROLE <compte> LOGIN PASSWORD '<.env>' IN ROLE sg_application;
-- Exception : l'attribut REPLICATION de Debezium ne s'hérite pas, il se pose sur le compte
-- de connexion lui-même (ALTER ROLE <compte_debezium> REPLICATION).
--
-- Script idempotent : on peut le rejouer. À exécuter dans la base métier (POSTGRES_DB),
-- après la création des tables de C-03.

DO $$
DECLARE r text;
BEGIN
    FOREACH r IN ARRAY ARRAY[
        'sg_application',        -- générateur et applications métier (A)
        'sg_cdc',                -- lecture pour Debezium (A)
        'sg_service_client',     -- demandes des personnes : accès, rectification, effacement
        'sg_ecriture_gold',      -- export de la Gold vers Postgres (B, phase 8)
        'sg_lecture_publication' -- Power BI Desktop (B, D-007) : vues publiables seulement
    ] LOOP
        IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = r) THEN
            EXECUTE format('CREATE ROLE %I NOLOGIN', r);
        END IF;
    END LOOP;
END $$;

-- Personne n'a de droit implicite sur le schéma public.
REVOKE ALL ON SCHEMA public FROM PUBLIC;
REVOKE ALL ON ALL TABLES IN SCHEMA public FROM PUBLIC;

-- Application : lecture et écriture des tables métier, pas de DDL.
GRANT USAGE ON SCHEMA public TO sg_application;
GRANT SELECT, INSERT, UPDATE, DELETE ON poste, client, contrat, compteur, intervention
    TO sg_application;

-- CDC : lecture seule de toutes les tables publiées (le CDC copie la ligne entière).
GRANT USAGE ON SCHEMA public TO sg_cdc;
GRANT SELECT ON poste, client, contrat, compteur, intervention TO sg_cdc;

-- Service client : identité du client uniquement (ni contrats, ni consommation).
-- L'effacement à la source est une ANONYMISATION de la fiche (UPDATE des colonnes PII à
-- NULL) : contrat et compteur référencent client, et l'historique des contrats peut être
-- soumis à une obligation de conservation.
GRANT USAGE ON SCHEMA public TO sg_service_client;
GRANT SELECT (client_id, prenom, nom, cin, adresse, telephone, email, type_client) ON client
    TO sg_service_client;
GRANT UPDATE (prenom, nom, cin, adresse, telephone, email) ON client TO sg_service_client;

-- Gold exportée (phase 8) : deux schémas.
--   gold         tables complètes, réservées au job d'export de B ;
--   publication  vues destinées à Power BI : sans niveau client, segments masqués sous le
--                seuil k (3 compteurs, voir le catalogue).
CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS publication;
REVOKE ALL ON SCHEMA gold, publication FROM PUBLIC;
GRANT USAGE, CREATE ON SCHEMA gold, publication TO sg_ecriture_gold;
GRANT USAGE ON SCHEMA publication TO sg_lecture_publication;
GRANT SELECT ON ALL TABLES IN SCHEMA publication TO sg_lecture_publication;
-- Les vues créées plus tard par le job d'export (qui fait SET ROLE sg_ecriture_gold)
-- seront lisibles par Power BI sans nouveau GRANT.
ALTER DEFAULT PRIVILEGES FOR ROLE sg_ecriture_gold IN SCHEMA publication
    GRANT SELECT ON TABLES TO sg_lecture_publication;
