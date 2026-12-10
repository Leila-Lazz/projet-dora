#!/usr/bin/env bash
# Demonstration qualite sur un bac a sable : rejets, quarantaine et fichier refuse.
#
# Les donnees fournies ne contiennent aucune ligne invalide. tests/make_fixtures.py fabrique
# 3 journees avec des anomalies connues (docs/03_qualite_et_audit.md, section 3.4) :
#   2026-03-01  10 lignes invalides + 1 doublon  -> 11 rejets, journee publiee
#   2026-03-02  20 % de lignes invalides          -> journee en quarantaine
#   2026-03-03  deux colonnes inversees           -> fichier refuse (HEADER_CONTRACT)
# Le bac a sable vit dans un data lake separe : la zone raw reelle n'est jamais touchee.
#
# Usage : ./scripts/demo_sandbox.sh <dossier datalake fourni>
# Variables : SANDBOX_BASE (defaut /user/<id>/datalake_sandbox)
#             SANDBOX_DB   (defaut <base Hive>_sandbox)
. "$(dirname "$0")/common.sh"

SRC="${1:?usage: $0 <dossier datalake local fourni>}"
SANDBOX_BASE="${SANDBOX_BASE:-/user/${VIGIE_USER}/datalake_sandbox}"
SANDBOX_DB="${SANDBOX_DB:-${HIVE_DB}_sandbox}"
D="$(dirname "$0")"

# garde-fou : on ne supprime et ne reecrit que le bac a sable
case "$SANDBOX_BASE" in
  *_sandbox) ;;
  *) echo "SANDBOX_BASE doit se terminer par _sandbox : $SANDBOX_BASE" >&2; exit 1 ;;
esac
[ "$SANDBOX_BASE" != "$HDFS_BASE" ] || { echo "le bac a sable ne peut pas etre $HDFS_BASE" >&2; exit 1; }
[ -f "$SRC/raw/application_logs/year=2025/month=12/day=01/application_logs.csv" ] || {
  echo "$SRC ne contient pas la journee 2025-12-01 qui sert de modele au bac a sable" >&2; exit 1; }

LOCAL="$(mktemp -d)"
trap 'rm -rf "$LOCAL"' EXIT

log "Generation du bac a sable (3 journees avec anomalies)"
python3 "${VIGIE_HOME}/tests/make_fixtures.py" "$SRC" "$LOCAL/datalake_sandbox"

log "Remise a zero de ${SANDBOX_BASE}"
if hdfs dfs -test -d "$SANDBOX_BASE"; then
  # raw est protege par 01_ingest_raw.sh (lecture seule, snapshot) : on leve la protection
  for s in $(hdfs dfs -ls "$SANDBOX_BASE/raw/.snapshot" 2>/dev/null | awk 'NR > 1 {print $NF}' \
             | xargs -n1 basename 2>/dev/null); do
    hdfs dfs -deleteSnapshot "$SANDBOX_BASE/raw" "$s"
  done
  hdfs dfsadmin -disallowSnapshot "$SANDBOX_BASE/raw" >/dev/null 2>&1 || true
  hdfs dfs -chmod -R u+w "$SANDBOX_BASE" >/dev/null 2>&1 || true
  hdfs dfs -rm -r -f -skipTrash "$SANDBOX_BASE" >/dev/null
fi
beeline_csv "DROP DATABASE IF EXISTS ${SANDBOX_DB} CASCADE" >/dev/null || true
echo "  bac a sable vide"

"$D/01_ingest_raw.sh" "$LOCAL/datalake_sandbox" "$SANDBOX_BASE"

# refine suffit : les regles qualite, la quarantaine et le controle d'en-tete y sont appliques.
# Une journee en quarantaine donne une etape WARNING, pas un echec du job.
"$D/02_run_spark.sh" --base "$SANDBOX_BASE" --steps refine

"$D/03_hive.sh" --base "$SANDBOX_BASE" --db "$SANDBOX_DB"

log "Resultats de la demonstration (${SANDBOX_DB})"
cat > "$LOCAL/demo.sql" <<EOF
USE ${SANDBOX_DB};
SELECT event_date, reject_reason, COUNT(*) AS rejected_rows
FROM audit_rejects GROUP BY event_date, reject_reason ORDER BY event_date, reject_reason;
SELECT event_date, rows_checked, rows_rejected, reject_ratio, gate_status
FROM v_quality_by_day ORDER BY event_date;
SELECT check_name, rel_path, status, substr(detail, 1, 60) AS detail
FROM audit_file_checks WHERE status = 'REFUSED';
SELECT event_date, COUNT(*) AS published_rows FROM events GROUP BY event_date;
EOF
out="$(beeline_file "$LOCAL/demo.sql" "$SANDBOX_BASE" "$SANDBOX_DB" 2>&1)" || {
  printf '%s\n' "$out" >&2; exit 1; }
printf '%s\n' "$out" | tr '\r' '\n' | sed -E 's/^null +//; /^null$/d' \
  | grep -v -E '^$|^SLF4J|Unknown output format|^[0-9]{4}-[0-9]{2}-[0-9]{2}[ T][0-9:,.]+ (WARN|INFO)' \
  || true

echo
echo "  Dans beeline : USE ${SANDBOX_DB};  (requetes de docs/06_demo_10min.md, partie qualite)"
