#!/usr/bin/env bash
# Depot du datalake/ fourni dans HDFS en conservant son organisation.
#   - raw est en ajout seul : une journee deja presente n'est jamais ecrasee
#   - un manifeste (taille, lignes, md5 de chaque fichier) est ecrit dans audit/ingestion
#   - un snapshot HDFS de raw fige l'etat depose quand l'administrateur l'autorise
# Usage : ./scripts/01_ingest_raw.sh <chemin local du dossier datalake> [base HDFS cible]
. "$(dirname "$0")/common.sh"

SRC="${1:?usage: $0 <dossier datalake local> [base hdfs]}"
BASE="${2:-$HDFS_BASE}"
SRC="$(cd "$SRC" && pwd)"
TODAY="$(date +%F)"
[ -d "$SRC/raw/application_logs" ] || { echo "$SRC/raw/application_logs introuvable" >&2; exit 1; }

log "Creation des zones dans ${BASE}"
hdfs dfs -mkdir -p "$BASE"/{raw/application_logs,reference,processed,audit/ingestion,audit/rejects,audit/hive_checks}

log "Referentiels (remplaces : ce sont des donnees de reference courantes)"
# Deux organisations acceptees : reference/<nom>/<fichier>.csv (dossier par referentiel)
# ou reference/<nom>.csv (fichiers a plat). Spark lit toujours reference/<nom>/ dans HDFS.
[ -d "$SRC/reference" ] || { echo "$SRC/reference introuvable" >&2; exit 1; }
refs=0
for item in "$SRC"/reference/*; do
  [ -e "$item" ] || continue
  if [ -d "$item" ]; then
    name="$(basename "$item")"
    files=("$item"/*.csv)
  elif [ "${item##*.}" = "csv" ]; then
    name="$(basename "$item" .csv)"
    files=("$item")
  else
    continue
  fi
  [ -e "${files[0]}" ] || { echo "  reference/$name : aucun fichier CSV, ignore" >&2; continue; }
  hdfs dfs -mkdir -p "$BASE/reference/$name"
  hdfs dfs -put -f "${files[@]}" "$BASE/reference/$name/"
  echo "  reference/$name"
  refs=$((refs + 1))
done
[ "$refs" -gt 0 ] || { echo "aucun referentiel trouve dans $SRC/reference" >&2; exit 1; }

log "Logs bruts (ajout seul)"
hdfs dfs -chmod -R u+w "$BASE/raw" 2>/dev/null || true   # reouverture le temps du depot
added=0; skipped=0
while IFS= read -r day_dir; do
  rel="${day_dir#"$SRC"/}"
  if hdfs dfs -test -d "$BASE/$rel" 2>/dev/null; then
    skipped=$((skipped + 1))
  else
    hdfs dfs -mkdir -p "$BASE/$rel"
    hdfs dfs -put "$day_dir"/*.csv "$BASE/$rel/"
    added=$((added + 1))
  fi
done < <(find "$SRC/raw/application_logs" -mindepth 3 -maxdepth 3 -type d -name 'day=*' | sort)
echo "  journees ajoutees : $added - deja presentes (non modifiees) : $skipped"

log "Manifeste d'ingestion"
MANIFEST="$(mktemp)"
echo "rel_path,size_bytes,line_count,md5,ingested_at" > "$MANIFEST"
( cd "$SRC" && find raw -type f -name '*.csv' | sort | while read -r f; do
    printf '%s,%s,%s,%s,%s\n' "$f" "$(stat -c%s "$f")" "$(wc -l < "$f" | tr -d ' ')" \
      "$(md5sum "$f" | cut -d' ' -f1)" "$(date -u +%FT%TZ)"
  done ) >> "$MANIFEST"
hdfs dfs -mkdir -p "$BASE/audit/ingestion/ingest_date=$TODAY"
hdfs dfs -put -f "$MANIFEST" "$BASE/audit/ingestion/ingest_date=$TODAY/manifest.csv"
echo "  $(($(wc -l < "$MANIFEST") - 1)) fichiers references"
rm -f "$MANIFEST"

log "Protection de la zone raw"
hdfs dfs -chmod -R a-w "$BASE/raw" 2>/dev/null && echo "  raw en lecture seule (effectif si les permissions HDFS sont actives)"
if hdfs dfsadmin -allowSnapshot "$BASE/raw" >/dev/null 2>&1; then
  hdfs dfs -createSnapshot "$BASE/raw" "ingest-$(date +%Y%m%d-%H%M%S)" >/dev/null \
    && echo "  snapshot HDFS cree : hdfs dfs -ls $BASE/raw/.snapshot"
else
  echo "  snapshot non autorise pour ce compte (droit administrateur requis) : etape ignoree"
fi

hdfs dfs -du -s -h "$BASE"/raw "$BASE"/reference
