#!/usr/bin/env bash
# Chaine complete depuis le dossier datalake/ fourni.
# Usage : VIGIE_ENV=docker ./scripts/run_all.sh /chemin/vers/datalake
. "$(dirname "$0")/common.sh"
SRC="${1:?usage: $0 <dossier datalake local>}"
D="$(dirname "$0")"
started=$(date +%s)
"$D/00_check_env.sh"
"$D/01_ingest_raw.sh" "$SRC"
"$D/02_run_spark.sh"
"$D/03_hive.sh"
"$D/04_hbase.sh"
"$D/05_verify.sh"
log "Chaine terminee en $(( $(date +%s) - started )) s"
