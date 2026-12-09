#!/usr/bin/env bash
# Charge dans HBase les exports produits par Spark (processed/serving/hbase/<table>).
#
# Usage :
#   ./scripts/04_hbase.sh                         namespace HBASE_NS de conf/<env>.env
#   ./scripts/04_hbase.sh --base <hdfs> --ns <namespace>
#
# Etapes :
#   1. recuperation des TSV exportes par Spark (une seule commande HDFS)
#   2. (re)creation du namespace et des 4 tables      -> hbase/01_create_tables.rb
#   3. chargement par lots (BufferedMutator)          -> hbase/load_tsv.rb
# Les RowKey sont calculees par Spark (spark/vigie/serving.py) : ce script ne fait que charger.
# Le controle "lignes HBase = lignes exportees" est fait par scripts/05_verify.sh.
. "$(dirname "$0")/common.sh"

BASE="$HDFS_BASE"
NS="$HBASE_NS"
while [ $# -gt 0 ]; do
  case "$1" in
    --base) BASE="${2:?--base attend un chemin HDFS}"; shift 2 ;;
    --ns)   NS="${2:?--ns attend un namespace}"; shift 2 ;;
    *) echo "option inconnue : $1" >&2; exit 1 ;;
  esac
done

TABLES="incident app_health sla_feed request_idx"
SRC="${BASE}/processed/serving/hbase"
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

hbase_script() {   # hbase_script <fichier.rb> : execution non interactive, sortie sans bruit SLF4J
  local out rc=0
  out="$(hbase shell -n "$1" < /dev/null 2>&1)" || rc=$?
  # retire la journalisation, la premiere ligne lue (encore affichee par IRB) et les
  # durees "Took x seconds" (sans retour a la ligne : le message suivant y est colle)
  printf '%s\n' "$out" | sed -E 's/^Took [0-9.]+ seconds *//' \
    | grep -v -E '^$|^SLF4J|^[0-9-]+ [0-9:,]+ (WARN|INFO)|^hbase:[0-9]+:[0-9]+> |^=> false$' \
    || true
  return "$rc"
}

log "Exports Spark : ${SRC}"
for t in $TABLES; do
  hdfs dfs -test -d "${SRC}/${t}" || {
    echo "export manquant : ${SRC}/${t} (lancer d'abord ./scripts/02_run_spark.sh --steps serve)" >&2
    exit 1
  }
done
hdfs dfs -get "$SRC" "$TMP/exports"
LOADS=""
for t in $TABLES; do
  # Spark ecrit un seul fichier part-* par export (coalesce(1)), en-tete compris
  files=("$TMP/exports/$t"/part-*)
  [ "${#files[@]}" -eq 1 ] || { echo "$t : ${#files[@]} fichiers part-* au lieu d'un seul" >&2; exit 1; }
  mv "${files[0]}" "$TMP/$t.tsv"
  printf '  %-12s %8d lignes a charger\n' "$t" "$(($(wc -l < "$TMP/$t.tsv") - 1))"
  LOADS+="${t}=${TMP}/${t}.tsv "
done

log "Tables HBase du namespace ${NS}"
VIGIE_NS="$NS" hbase_script "${VIGIE_HOME}/hbase/01_create_tables.rb"

log "Chargement"
VIGIE_NS="$NS" VIGIE_LOADS="$LOADS" hbase_script "${VIGIE_HOME}/hbase/load_tsv.rb"

echo "  demonstration : VIGIE_NS=${NS} hbase shell ${VIGIE_HOME}/hbase/02_demo_queries.rb"
