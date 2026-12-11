# Générateur de données (phase 2, A)

Toutes les commandes se lancent depuis la racine du dépôt (PowerShell, Python 3.11).

```powershell
py -3.11 -m venv .venv
.venv\Scripts\python -m pip install -r ingestion/requirements.txt
.venv\Scripts\python -m ingestion.generator.generate_data historique
```

| Commande | Effet |
|---|---|
| `reference` | écrit les cinq tables en CSV (`--postgres` les charge aussi) |
| `historique` | écrit les relevés en Parquet et remplace l'existant |
| `direct --slots 4` | continue après l'historique (`--sink stdout`, `jsonl` ou `kafka`, `--speed 900`) |
| `publier --date-debut 2026-11-01 --date-fin 2026-11-30` | envoie une période de l'historique dans Kafka |
| `muter --count 10` | modifie contrats et interventions dans Postgres (événements CDC) |

## Volumes

| Fichier (`--config`, avant la commande) | Compteurs | Période | Relevés |
|---|---|---|---|
| `ingestion/generator/config.yaml` (défaut) | 400 | 05/10 au 30/11/2026 | environ 2,2 millions |
| `ingestion/generator/config_complet.yaml` | 1 000 | 12 mois | environ 35 millions |

Les capacités des postes sont calibrées sur la période du fichier choisi : environ 15 % des postes dépassent leur capacité. La référence, l'historique et le direct doivent donc utiliser le même fichier.

## À savoir
- `direct` reprend là où il s'est arrêté ; relancer `historique` repart de zéro (et efface `data/direct`).
- Si `direct` est coupé pendant un envoi, le quart d'heure en cours peut être renvoyé : Silver dédoublonne sur (`compteur_id`, `mesure_ts`).
- Après un changement de configuration, relancer `historique` avant `direct`.
- Codes de retour : `0` succès, `1` erreur technique.

## Tests

```powershell
.venv\Scripts\python -m pytest ingestion/tests
```
