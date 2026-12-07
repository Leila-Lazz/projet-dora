#!/usr/bin/env bash
# Verifie que les composants repondent avant de lancer quoi que ce soit.
. "$(dirname "$0")/common.sh"

log "Environnement ${VIGIE_ENV} - utilisateur ${VIGIE_USER} - base HDFS ${HDFS_BASE}"
for cmd in hdfs spark-submit beeline hbase python3; do
  if command -v "$cmd" >/dev/null 2>&1; then echo "  ok  $cmd"; else echo "  KO  $cmd introuvable"; exit 1; fi
done

if hdfs dfsadmin -safemode get 2>/dev/null | grep -q "ON"; then
  warn "NameNode en safe mode : tentative de sortie"
  hdfs dfsadmin -safemode leave || true
fi
hdfs dfs -mkdir -p "/user/${VIGIE_USER}"
hdfs dfs -test -d "/user/${VIGIE_USER}" && echo "  ok  HDFS /user/${VIGIE_USER}"
spark-submit --version 2>&1 | grep -m1 -i "version" | sed 's/^/  ok  spark /'
beeline_csv "SELECT 'hive ok'" | sed 's/^/  ok  /' || { echo "  KO  HiveServer2 injoignable"; exit 1; }
echo "status" | hbase shell -n 2>/dev/null | grep -m1 -E "servers|active master" | sed 's/^/  ok  hbase /' \
  || warn "HBase ne repond pas"
