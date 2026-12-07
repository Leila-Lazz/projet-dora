#!/usr/bin/env bash
# Fonctions et variables partagees par tous les scripts.
# VIGIE_ENV=docker (defaut) ou cluster
set -euo pipefail

VIGIE_HOME="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
VIGIE_ENV="${VIGIE_ENV:-docker}"
ENV_FILE="${VIGIE_HOME}/conf/${VIGIE_ENV}.env"
[ -f "$ENV_FILE" ] || { echo "Environnement inconnu : $ENV_FILE" >&2; exit 1; }
# shellcheck disable=SC1090
. "$ENV_FILE"

log()  { printf '\n\033[1m[%s] %s\033[0m\n' "$(date +%H:%M:%S)" "$*"; }
warn() { printf '[WARN] %s\n' "$*" >&2; }

beeline_file() {   # beeline_file <fichier.sql> [base hdfs] [base hive]
  local file="$1" base="${2:-$HDFS_BASE}" db="${3:-$HIVE_DB}"
  beeline -u "$BEELINE_URL" -n "$VIGIE_USER" --silent=true --showHeader=true \
    --outputformat=table2 \
    --hivevar DB="$db" --hivevar BASE="$base" \
    --hivevar DBDIR="/user/${VIGIE_USER}/hive/${db}.db" \
    -f "$file"
}

beeline_csv() {    # beeline_csv "<requete>" : resultat brut sans en-tete
  beeline -u "$BEELINE_URL" -n "$VIGIE_USER" --silent=true --showHeader=false \
    --outputformat=csv2 -e "$1" 2>/dev/null
}
