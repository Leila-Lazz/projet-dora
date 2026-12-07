#!/usr/bin/env bash
# Remet le projet a zero pour une nouvelle demonstration.
#   ./scripts/reset.sh          -> supprime processed, audit (sauf manifestes), tables Hive et HBase
#   ./scripts/reset.sh --all    -> supprime aussi raw et reference (snapshots compris)
. "$(dirname "$0")/common.sh"
BASE="$HDFS_BASE"
read -r -p "Supprimer les donnees produites sous ${BASE} ? [o/N] " answer
[ "$answer" = "o" ] || exit 0

hdfs dfs -rm -r -f -skipTrash "$BASE/processed" "$BASE/audit/runs" "$BASE/audit/outputs" \
  "$BASE/audit/run_reports" "$BASE/audit/rejects" "$BASE/audit/dq_results" "$BASE/audit/dq_rules" \
  "$BASE/audit/file_checks" "$BASE/audit/day_fingerprints" "$BASE/audit/hive_checks" >/dev/null 2>&1 || true
beeline_csv "DROP DATABASE IF EXISTS ${HIVE_DB} CASCADE" >/dev/null || true
printf "disable_all '%s:.*'\ny\ndrop_all '%s:.*'\ny\n" "$HBASE_NS" "$HBASE_NS" | hbase shell -n >/dev/null 2>&1 || true

if [ "${1:-}" = "--all" ]; then
  for s in $(hdfs dfs -ls "$BASE/raw/.snapshot" 2>/dev/null | awk '{print $NF}' | xargs -n1 basename 2>/dev/null); do
    hdfs dfs -deleteSnapshot "$BASE/raw" "$s"
  done
  hdfs dfsadmin -disallowSnapshot "$BASE/raw" >/dev/null 2>&1 || true
  hdfs dfs -chmod -R u+w "$BASE" >/dev/null 2>&1 || true
  hdfs dfs -rm -r -f -skipTrash "$BASE" >/dev/null
fi
echo "Reinitialisation terminee"
