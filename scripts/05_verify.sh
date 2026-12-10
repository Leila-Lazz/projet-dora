#!/usr/bin/env bash
# Controles de coherence de bout en bout, apres ingestion, Spark, Hive et HBase.
#
# Usage :
#   ./scripts/05_verify.sh
#   ./scripts/05_verify.sh --base <hdfs> --db <base Hive> --ns <namespace HBase>
#
# Controles :
#   RAW_MD5              md5 de chaque fichier raw = md5 du manifeste d'ingestion (raw intact)
#   HIVE_PARTITIONS      SHOW PARTITIONS = dossiers HDFS, pour 5 tables
#   RAW_VS_MANIFEST      lignes lues par Hive dans raw = lignes du manifeste (hors en-tetes)
#   RAW_VS_PUBLISHED     lignes raw = publiees + rejetees + lignes valides des jours en quarantaine
#   EVENTS_FILES         un fichier Parquet par partition dans processed/events
#   HBASE_ROWS           lignes de chaque table HBase = lignes exportees par Spark
#   HBASE_NOT_FULL_COPY  HBase contient moins de lignes que processed/events
# Les resultats sont ecrits dans audit/hive_checks/check_date=<jour>/ (table audit_hive_checks).
# Code retour 1 si au moins un controle est KO.
. "$(dirname "$0")/common.sh"

BASE="$HDFS_BASE"
DB="$HIVE_DB"
NS="$HBASE_NS"
while [ $# -gt 0 ]; do
  case "$1" in
    --base) BASE="${2:?--base attend un chemin HDFS}"; shift 2 ;;
    --db)   DB="${2:?--db attend un nom de base}"; shift 2 ;;
    --ns)   NS="${2:?--ns attend un namespace}"; shift 2 ;;
    *) echo "option inconnue : $1" >&2; exit 1 ;;
  esac
done

TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT
CHECKS="$TMP/checks.csv"
: > "$CHECKS"
NOW="$(date -u +%FT%TZ)"
TODAY="$(date -u +%F)"

check() {   # check <nom> <cible> <attendu> <observe> [detail] : OK si attendu = observe
  local status=KO
  [ "$3" = "$4" ] && status=OK
  record "$1" "$2" "$3" "$4" "$status" "${5:-}"
}

record() {  # record <nom> <cible> <attendu> <observe> <statut> [detail]
  local detail="${6//,/;}"
  printf '%s,%s,%s,%s,%s,%s,%s\n' "$NOW" "$1" "$2" "$3" "$4" "$5" "$detail" >> "$CHECKS"
  printf '  %-2s  %-20s %-26s attendu=%-10s observe=%-10s %s\n' \
    "$([ "$5" = OK ] && echo ok || echo KO)" "$1" "$2" "$3" "$4" "$detail"
}

hive_rows() {   # hive_rows "<requetes>" : resultat csv sans en-tete, bruit du beeline retire
  beeline_csv "USE ${DB}; $1" | tr '\r' '\n' | sed -E 's/^null *//' | grep -v -E '^$'
}

# --------------------------------------------------------------------- raw intact
log "Integrite de la zone raw (md5)"
manifest_dir="$(hdfs dfs -ls -d "${BASE}/audit/ingestion/ingest_date=*" 2>/dev/null \
  | awk '{print $NF}' | sort | tail -1)"
[ -n "$manifest_dir" ] || { echo "aucun manifeste dans ${BASE}/audit/ingestion" >&2; exit 1; }
hdfs dfs -cat "${manifest_dir}/manifest.csv" | tail -n +2 | grep -v '^$' > "$TMP/manifest.csv"
# une seule commande HDFS pour rapatrier tout le raw (une JVM par fichier serait trop lente)
mkdir -p "$TMP/raw"
hdfs dfs -get "${BASE}/raw/application_logs" "$TMP/raw/"
identical=0; total=0; diff_files=""
while IFS=, read -r rel_path _size _lines md5 _at; do
  total=$((total + 1))
  local_file="$TMP/raw/application_logs/${rel_path#raw/application_logs/}"
  if [ -f "$local_file" ] && [ "$(md5sum < "$local_file" | cut -d' ' -f1)" = "$md5" ]; then
    identical=$((identical + 1))
  else
    diff_files="${diff_files} ${rel_path}"
  fi
done < "$TMP/manifest.csv"
check RAW_MD5 "raw/application_logs" "$total" "$identical" \
  "fichiers identiques au manifeste ${manifest_dir##*/}${diff_files:+ - differents :$diff_files}"
rm -rf "$TMP/raw"

# --------------------------------------------------------------- partitions Hive
log "Partitions Hive / dossiers HDFS"
declare -A LOCATION=(
  [raw_application_logs]="raw/application_logs"
  [events]="processed/events"
  [app_daily_kpi]="processed/app_daily_kpi"
  [incidents]="processed/incidents"
  [audit_dq_results]="audit/dq_results"
)
TABLES="raw_application_logs events app_daily_kpi incidents audit_dq_results"
globs=(); sql=""
for t in $TABLES; do
  if [ "$t" = raw_application_logs ]; then
    globs+=("${BASE}/${LOCATION[$t]}/year=*/month=*/day=*")
  else
    globs+=("${BASE}/${LOCATION[$t]}/*=*")
  fi
  sql+="SELECT '#${t}'; SHOW PARTITIONS ${t}; "
done
hdfs dfs -ls -d "${globs[@]}" 2>/dev/null | awk '{print $NF}' > "$TMP/hdfs_dirs.txt" || true
hive_rows "$sql" > "$TMP/hive_parts.txt"
for t in $TABLES; do
  prefix="${BASE}/${LOCATION[$t]}/"
  grep -F "$prefix" "$TMP/hdfs_dirs.txt" | sed "s#^.*${LOCATION[$t]}/##" | sort > "$TMP/h_$t"
  awk -v t="#$t" '/^#/ { on = ($0 == t); next } on && /=/' "$TMP/hive_parts.txt" | sort > "$TMP/m_$t"
  missing="$(comm -23 "$TMP/h_$t" "$TMP/m_$t" | head -3 | tr '\n' ' ')"
  extra="$(comm -13 "$TMP/h_$t" "$TMP/m_$t" | head -3 | tr '\n' ' ')"
  status=OK
  if [ -n "$missing$extra" ]; then status=KO; fi
  record HIVE_PARTITIONS "$t" "$(wc -l < "$TMP/h_$t" | tr -d ' ')" \
    "$(wc -l < "$TMP/m_$t" | tr -d ' ')" "$status" \
    "${missing:+absentes de Hive : $missing}${extra:+sans dossier HDFS : $extra}"
done

# ------------------------------------------------------------------ volumes Hive
log "Volumes (Hive)"
hive_rows "
SELECT 'raw', COUNT(*) FROM v_raw_logs
UNION ALL SELECT 'events', COUNT(*) FROM events
UNION ALL SELECT 'rejects', COUNT(*) FROM audit_rejects
UNION ALL SELECT 'quarantined', COALESCE(SUM(rows_checked - rows_rejected), 0)
  FROM (SELECT DISTINCT event_date, rows_checked, rows_rejected
        FROM audit_dq_results WHERE gate_status = 'QUARANTINED') q;" > "$TMP/volumes.csv"
vol() { awk -F, -v k="$1" '$1 == k { print $2 }' "$TMP/volumes.csv"; }
raw_rows="$(vol raw)"; events_rows="$(vol events)"
rejected_rows="$(vol rejects)"; quarantined_rows="$(vol quarantined)"
manifest_rows="$(awk -F, '{ s += $3 - 1 } END { print s + 0 }' "$TMP/manifest.csv")"
check RAW_VS_MANIFEST "raw_application_logs" "$manifest_rows" "$raw_rows" \
  "lignes du manifeste hors en-tete / lignes lues par Hive"
check RAW_VS_PUBLISHED "events" "$raw_rows" \
  "$((events_rows + rejected_rows + quarantined_rows))" \
  "publiees ${events_rows} + rejetees ${rejected_rows} + quarantaine ${quarantined_rows}"

# --------------------------------------------------------------- fichiers events
log "Fichiers de processed/events"
hdfs dfs -ls -R "${BASE}/processed/events" 2>/dev/null \
  | awk '$1 !~ /^d/ && $NF ~ /\/event_date=[^/]+\/[^._][^/]*$/ { print $NF }' > "$TMP/event_files.txt"
event_parts="$(sed -E 's#/[^/]+$##' "$TMP/event_files.txt" | sort -u | wc -l | tr -d ' ')"
event_files="$(wc -l < "$TMP/event_files.txt" | tr -d ' ')"
check EVENTS_FILES "processed/events" "$event_parts" "$event_files" \
  "un fichier Parquet par partition event_date"

# ------------------------------------------------------------------------ HBase
log "HBase : namespace ${NS}"
SRC="${BASE}/processed/serving/hbase"
hdfs dfs -get "$SRC" "$TMP/exports"
cat > "$TMP/count.rb" <<'EOF'
conf.verbose = false
conf.echo = false
java_import org.apache.hadoop.hbase.HBaseConfiguration
java_import org.apache.hadoop.hbase.TableName
java_import org.apache.hadoop.hbase.client.ConnectionFactory
java_import org.apache.hadoop.hbase.client.Scan
java_import org.apache.hadoop.hbase.filter.FirstKeyOnlyFilter
c = ConnectionFactory.createConnection(HBaseConfiguration.create)
ENV['VIGIE_TABLES'].split.each do |t|
  name = TableName.valueOf("#{ENV['VIGIE_NS']}:#{t}")
  n = -1
  if c.getAdmin.tableExists(name)
    scanner = c.getTable(name).getScanner(Scan.new.setFilter(FirstKeyOnlyFilter.new).setCaching(10000))
    n = 0
    n += 1 while scanner.next
    scanner.close
  end
  puts "VIGIE_COUNT #{t} #{n}"
end
c.close
exit
EOF
HB_TABLES="incident app_health sla_feed request_idx"
VIGIE_NS="$NS" VIGIE_TABLES="$HB_TABLES" hbase shell -n "$TMP/count.rb" < /dev/null 2>/dev/null \
  | grep '^VIGIE_COUNT' > "$TMP/hbase_counts.txt" || true
hbase_total=0
for t in $HB_TABLES; do
  exported=$(($(cat "$TMP/exports/$t"/part-* | wc -l) - 1))
  loaded="$(awk -v t="$t" '$2 == t { print $3 }' "$TMP/hbase_counts.txt")"
  loaded="${loaded:--1}"
  [ "$loaded" -ge 0 ] && hbase_total=$((hbase_total + loaded))
  check HBASE_ROWS "${NS}:${t}" "$exported" "$loaded" "lignes exportees par Spark / lignes HBase"
done
status=KO
if [ "$events_rows" -gt 0 ] && [ "$hbase_total" -lt "$events_rows" ]; then status=OK; fi
ratio="$(awk -v h="$hbase_total" -v e="$events_rows" 'BEGIN { if (e > 0) printf "%.1f", 100 * h / e }')"
record HBASE_NOT_FULL_COPY "$NS" "<${events_rows}" "$hbase_total" "$status" \
  "${ratio} lignes HBase pour 100 evenements"

# ----------------------------------------------------------------- publication
log "Publication dans ${BASE}/audit/hive_checks/check_date=${TODAY}"
target="${BASE}/audit/hive_checks/check_date=${TODAY}"
hdfs dfs -mkdir -p "$target"
hdfs dfs -put -f "$CHECKS" "${target}/checks_$(date -u +%H%M%S).csv"
beeline_csv "MSCK REPAIR TABLE ${DB}.audit_hive_checks SYNC PARTITIONS" > /dev/null || \
  warn "MSCK REPAIR audit_hive_checks a echoue (la table existe-t-elle ? lancer 03_hive.sh)"

ko="$(grep -c ',KO,' "$CHECKS" || true)"
total_checks="$(wc -l < "$CHECKS" | tr -d ' ')"
if [ "$ko" -gt 0 ]; then
  echo "  ${ko} controle(s) KO sur ${total_checks}"
  exit 1
fi
echo "  ${total_checks} controles OK"
