# governance/ : catalogue, rôles, sécurité et RGPD

**Propriétaire :** B (Btissam). Phase 9 : voir [docs/phases/phase_09_gouvernance_rgpd.md](../docs/phases/phase_09_gouvernance_rgpd.md). A réalise le DELETE et le VACUUM Delta de la démo d'effacement.

Organisation prévue :
- `catalogue/` : métadonnées des tables (propriétaire, couche, description, colonnes, sensibilité, lignage). Version simplifiée si l'encadrant l'accepte.
- `roles/` : matrice rôles × données × droits ; rôles du workspace Fabric ; principe du moindre privilège.
- `rgpd/` : registre des traitements (finalités, bases légales, catégories de données, durées de conservation), procédure d'effacement d'un client (profils de consommation) et requêtes de vérification.

Toutes les données personnelles du projet sont **fictives**.
