#!/usr/bin/env bash
# Parcours de bout en bout, depuis un clone vierge : générateur -> Kafka et Postgres -> Debezium ->
# Bronze -> Silver (+ Great Expectations) -> Gold -> prévision ML -> rejeu Kappa -> effacement RGPD.
#
#   bash scripts/e2e.sh                # parcours complet, pile neuve, tout est supprimé à la fin
#   bash scripts/e2e.sh --demo         # même parcours commenté, avec une pause entre les étapes
#   bash scripts/e2e.sh --garder       # garde la pile et ses données pour les regarder ensuite
#   bash scripts/e2e.sh --jours 12     # jours de relevés publiés (14 par défaut ; la prévision en exige 12)
#
# Prérequis : Docker Desktop (au moins 10 Go), Python 3.11, Git Bash sous Windows.
# La pile de développement doit être arrêtée (mêmes ports) : docker compose down.
# Code de retour : 0 tout est réussi, 1 une étape a échoué.
set -uo pipefail
cd "$(dirname "$0")/.."

DEMO=0; GARDER=0; JOURS=14
while [ $# -gt 0 ]; do
  case "$1" in
    --demo) DEMO=1 ;;
    --garder) GARDER=1 ;;
    --jours) shift; JOURS="${1:-10}" ;;
    -h|--help) sed -n '2,13p' "$0"; exit 0 ;;
    *) echo "option inconnue : $1" >&2; exit 1 ;;
  esac
  shift
done

# Projet Compose à part : volumes neufs, sans toucher à la pile de développement.
export COMPOSE_PROJECT_NAME="${E2E_PROJET:-smartgride2e}"
export MSYS_NO_PATHCONV=1
PROFILS="--profile base --profile lac --profile ml"
SPARK="docker compose $PROFILS exec -T spark python -m"
DEBUT_TOTAL=$(date +%s)
ECHECS=()

etape() { # etape "titre" "explication"
  echo; echo "=== $1"
  [ "$DEMO" = 1 ] && { echo "    $2"; read -r -p "    [Entrée pour lancer] " _; }
  ETAPE_DEBUT=$(date +%s)
}
fin() { # fin "titre" code
  local duree=$(( $(date +%s) - ETAPE_DEBUT ))
  if [ "$2" -eq 0 ]; then echo "[OK] $1 (${duree} s)"; else echo "[ECHEC] $1 (code $2, ${duree} s)"; ECHECS+=("$1"); fi
}
sans_barres() { tr '\r' '\n' | grep -vE '^\[Stage|WARN|ps: command|setLogLevel|Calculating Metrics|^$'; }

nettoyer() {
  if [ "$GARDER" = 0 ]; then
    echo; echo "Nettoyage : suppression de la pile $COMPOSE_PROJECT_NAME et de ses volumes"
    docker compose --profile base --profile lac --profile ml --profile orchestration --profile supervision down -v >/dev/null 2>&1
  fi
}
trap nettoyer EXIT

# --- 1. Prérequis -----------------------------------------------------------------------------
etape "Prérequis" "Docker en marche, ports libres, Python, fichier .env avec des secrets locaux."
ok=0
docker info >/dev/null 2>&1 || { echo "Docker ne répond pas : démarrer Docker Desktop"; ok=1; }
if docker ps --format '{{.Ports}}' 2>/dev/null | grep -qE '127\.0\.0\.1:(9092|5432|8083)->'; then
  echo "Les ports 9092, 5432 ou 8083 sont déjà pris : arrêter la pile (docker compose down)"; ok=1
fi
PY=""
for c in .venv/Scripts/python .venv/bin/python "../.venv/Scripts/python" python3 python; do
  if command -v "$c" >/dev/null 2>&1 && "$c" -c "import confluent_kafka, psycopg, pandas" >/dev/null 2>&1; then PY="$c"; break; fi
done
if [ -z "$PY" ] && [ "$ok" = 0 ]; then
  echo "Création de .venv et installation de ingestion/requirements.txt"
  python -m venv .venv && PY=".venv/Scripts/python" && { [ -x "$PY" ] || PY=".venv/bin/python"; } \
    && "$PY" -m pip install -q -r ingestion/requirements.txt || { echo "installation impossible"; ok=1; }
fi
[ "$ok" = 0 ] && { [ -f .env ] || "$PY" infra/preparer_env.py; }
fin "Prérequis" $ok
[ "$ok" != 0 ] && exit 1

# --- 2. Pile ----------------------------------------------------------------------------------
etape "Démarrer la pile (Postgres, Kafka, Debezium, MinIO, Spark, MLflow)" "Docker Compose avec les profils base, lac et ml."
docker compose $PROFILS up -d >/dev/null 2>&1; rc=$?
if [ $rc -eq 0 ]; then
  for i in $(seq 1 60); do
    curl -fs http://127.0.0.1:8083/connectors >/dev/null 2>&1 && curl -fs http://127.0.0.1:5000/health >/dev/null 2>&1 && break
    sleep 5
  done
  curl -fs http://127.0.0.1:8083/connectors >/dev/null 2>&1 || rc=1
fi
fin "Pile démarrée" $rc
[ $rc != 0 ] && exit 1

# --- 3. Données -------------------------------------------------------------------------------
etape "Générer les données" "Le générateur écrit l'historique, puis charge les tables de référence (postes, clients, contrats, compteurs) dans Postgres."
"$PY" -m ingestion.generator.generate_data historique | tail -1 \
  && "$PY" -m ingestion.generator.generate_data reference --postgres | tail -1
fin "Données générées" ${PIPESTATUS[0]}

etape "Brancher le CDC" "Debezium lit le journal de Postgres et publie chaque ligne dans un topic Kafka."
"$PY" -m ingestion.debezium.connecteur
fin "Connecteur Debezium" $?

FIN_PUBLI="2026-12-01"
DEBUT_PUBLI=$("$PY" -c "from datetime import date,timedelta; print(date(2026,12,1)-timedelta(days=$JOURS))")
etape "Publier $JOURS jours de relevés dans Kafka" "Un relevé par compteur toutes les 15 minutes, avec des anomalies voulues : manquants, doublons, retards, index incohérents, pics."
"$PY" -m ingestion.generator.generate_data publier --date-debut "$DEBUT_PUBLI" --date-fin "$FIN_PUBLI" 2>&1 | tail -1
fin "Relevés publiés" ${PIPESTATUS[0]}

# --- 4. Lac -----------------------------------------------------------------------------------
etape "Bronze : copie fidèle de Kafka" "Spark Structured Streaming écrit six tables Delta sur MinIO, sans doublon même si on relit Kafka."
$SPARK lakehouse.bronze.ingerer --mode une-fois 2>&1 | sans_barres | tail -3
fin "Ingestion Bronze" ${PIPESTATUS[0]}
$SPARK lakehouse.bronze.verifier 2>&1 | sans_barres
fin "Bronze identique à Kafka" ${PIPESTATUS[0]}

FENETRE=(--date-debut "$DEBUT_PUBLI 00:00:00" --date-fin "$FIN_PUBLI 00:00:00")
etape "Silver : nettoyage, quarantaine, pseudonymisation, contrôles" "Doublons, index incohérents et pics sont écartés vers la quarantaine, les trous courts sont comblés, les clients sont pseudonymisés ; Great Expectations valide le résultat."
$SPARK lakehouse.silver.construire "${FENETRE[@]}" 2>&1 | sans_barres | grep -E '^\[|taux_rejet|imputes|erreur'
fin "Silver et contrôles qualité" ${PIPESTATUS[0]}

etape "Gold : agrégats par poste et cube" "Charge horaire par poste, taux de charge, épisodes de surcharge, cube secteur x poste x tranche horaire x type de client (code de B)."
$SPARK scripts.gold_depuis_silver "${FENETRE[@]}" 2>&1 | sans_barres | grep -E 'OK\]|ECHEC|erreur|Traceback|Error' | sed 's/^INFO analytics.build : //'
fin "Gold et cube" ${PIPESTATUS[0]}

etape "Prévision : entraîner le modèle et prévoir les 24 h suivantes" "Modèle MLlib suivi dans MLflow ; les prévisions vont dans ml_results (code de B)."
$SPARK ml.pipeline --source gold --chemin-delta s3a://lake/gold --sortie delta --backtest-jours 2 2>&1 | sans_barres | tail -8
fin "Prévision et détection de surcharge" ${PIPESTATUS[0]}

etape "Contrôles de bout en bout" "Chaque couche contient des données, la quarantaine reste faible, les 24 horizons sont prévus."
$SPARK scripts.verifier_e2e bilan 2>&1 | sans_barres
fin "Bilan des couches" ${PIPESTATUS[0]}

# --- 5. Kappa et RGPD -------------------------------------------------------------------------
etape "Rejeu Kappa : tout reconstruire depuis Kafka" "On efface rien : Kafka est relu depuis le début dans des tables jetables, et on compare avec la production (lignes et sommes de contrôle)."
$SPARK scripts.kappa_replay "${FENETRE[@]}" 2>&1 | sans_barres | tail -4
fin "Rejeu Kappa reproductible" ${PIPESTATUS[0]}

CLIENT="CLI-000001"
etape "Droit à l'effacement : effacer $CLIENT" "Le script de B supprime le client du lac, le met sur la liste d'effacement ; Silver, recalculé, ne le réécrit plus."
$SPARK governance.rgpd.effacement --client-id "$CLIENT" --executer --racine s3a://lake --vacuum-heures 0 2>&1 | sans_barres | grep -E "^(OK|ECHEC|ERREUR)|inscrit|plan|Traceback" | cut -c1-160
fin "Effacement exécuté" ${PIPESTATUS[0]}
$SPARK lakehouse.silver.construire "${FENETRE[@]}" --sans-controle >/dev/null 2>&1
$SPARK scripts.verifier_e2e effacement "$CLIENT" 2>&1 | sans_barres
fin "Client effacé absent de Silver après recalcul" ${PIPESTATUS[0]}

# --- Bilan ------------------------------------------------------------------------------------
echo; echo "================================================================"
TOTAL=$(( $(date +%s) - DEBUT_TOTAL ))
if [ ${#ECHECS[@]} -eq 0 ]; then
  echo "[OK] Parcours de bout en bout réussi en ${TOTAL} s"; exit 0
fi
echo "[ECHEC] ${#ECHECS[@]} étape(s) en échec en ${TOTAL} s :"; printf '  - %s\n' "${ECHECS[@]}"; exit 1
