#!/usr/bin/env bash
# Expose le data lake dans Hive : base, tables externes, partitions et vues.
#
# Usage :
#   ./scripts/03_hive.sh                  base + tables externes + MSCK REPAIR + vues
#   ./scripts/03_hive.sh analyses         requetes d'analyse (hive/analyses/q*.sql)
#   ./scripts/03_hive.sh all              les deux
#   ./scripts/03_hive.sh analyses q05     une seule requete (prefixe du nom de fichier)
# Options (avant l'action) :
#   --base <chemin HDFS>   racine du data lake      (defaut : HDFS_BASE de conf/<env>.env)
#   --db <base Hive>       base Hive cible           (defaut : HIVE_DB de conf/<env>.env)
# Exemple bac a sable :
#   ./scripts/03_hive.sh --base /user/$USER/datalake_sandbox --db dora_vigie_${USER}_sandbox
#
# Le script est rejouable : les tables sont creees IF NOT EXISTS, les partitions sont
# resynchronisees (ajout et suppression) et les vues remplacees.
. "$(dirname "$0")/common.sh"

BASE="$HDFS_BASE"
DB="$HIVE_DB"
while [ $# -gt 0 ]; do
  case "$1" in
    --base) BASE="${2:?--base attend un chemin HDFS}"; shift 2 ;;
    --db)   DB="${2:?--db attend un nom de base}"; shift 2 ;;
    *) break ;;
  esac
done
ACTION="${1:-ddl}"
FILTER="${2:-q}"
HIVE_DIR="${VIGIE_HOME}/hive"

run_sql() {   # run_sql <fichier.sql>
  local file="$1" out rc=0
  echo "  -> ${file#"${VIGIE_HOME}"/}"
  out="$(beeline_file "$file" "$BASE" "$DB" 2>&1)" || rc=$?
  # Le beeline de Spark (premier dans le PATH de l'image) affiche une ligne de progression
  # "null" par instruction, collee en debut de ligne par des retours chariot : on la retire,
  # ainsi que les traces de journalisation. Les messages d'erreur sont conserves.
  # Ce beeline ne connait pas non plus le format table2 de common.sh (repli sur table).
  # Sous chaque EXPLAIN DEPENDENCY, on resume le nombre de partitions que Hive va lire.
  printf '%s\n' "$out" | tr '\r' '\n' | sed -E 's/^null +//; s/^null(Error)/\1/; /^null$/d' \
    | grep -v -E '^$|^SLF4J|^[0-9]{4}-[0-9]{2}-[0-9]{2}[ T][0-9:,.]+ (WARN|INFO)|Unknown output format' \
    | awk '{ print }
           /"input_partitions"/ { n = gsub(/"partitionName"/, "&"); printf "  => %d partition(s) lue(s)\n", n }' \
    || true
  if [ "$rc" -ne 0 ]; then
    echo "ECHEC Hive sur ${file#"${VIGIE_HOME}"/} (code ${rc})" >&2
    exit 1
  fi
}

ddl() {
  log "Hive : base ${DB} sur ${BASE}"
  hdfs dfs -test -d "$BASE" || { echo "data lake introuvable : $BASE" >&2; exit 1; }
  for file in "$HIVE_DIR"/0[0-6]_*.sql; do
    run_sql "$file"
  done

  log "Partitions enregistrees dans ${DB}"
  # une seule session beeline : chaque SHOW PARTITIONS est precede d'un marqueur
  local sql="" t
  for t in $PARTITIONED_TABLES; do
    sql+="SELECT '#${t}'; SHOW PARTITIONS ${DB}.${t}; "
  done
  beeline_csv "$sql" | tr '\r' '\n' | sed -E 's/^null *//' | awk '
    /^#/ { if (name) printf "  %-28s %5d partition(s)\n", name, n; name = substr($0, 2); n = 0; next }
    /=/  { n++ }
    END  { if (name) printf "  %-28s %5d partition(s)\n", name, n }'
}

# tables partitionnees (les autres sont de petites tables sans partition)
PARTITIONED_TABLES="raw_application_logs events app_hourly_health app_daily_kpi team_daily_kpi
  incidents audit_ingestion_manifest audit_rejects audit_dq_results audit_file_checks audit_runs
  audit_outputs audit_hive_checks"

analyses() {
  log "Analyses Hive sur ${DB}"
  local found=0
  for file in "$HIVE_DIR"/analyses/"$FILTER"*.sql; do
    [ -f "$file" ] || continue
    found=1
    printf '\n\033[1m%s\033[0m\n' "$(sed -n 's/^-- *//p;q' "$file")"
    run_sql "$file"
  done
  [ "$found" = 1 ] || { echo "aucune requete ne correspond a '$FILTER'" >&2; exit 1; }
}

case "$ACTION" in
  ddl)      ddl ;;
  analyses) analyses ;;
  all)      ddl; analyses ;;
  *) echo "action inconnue : $ACTION (ddl | analyses | all)" >&2; exit 1 ;;
esac
