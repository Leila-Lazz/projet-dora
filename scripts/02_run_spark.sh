#!/usr/bin/env bash
# Lance le pipeline Spark. Les arguments sont transmis au job, exemples :
#   ./scripts/02_run_spark.sh                                  # tout le data lake
#   ./scripts/02_run_spark.sh --from 2026-01-15 --to 2026-01-15 --steps refine,kpi
#   ./scripts/02_run_spark.sh --base /user/$USER/datalake_sandbox --steps refine
. "$(dirname "$0")/common.sh"

BUILD="${VIGIE_HOME}/build"
mkdir -p "$BUILD"
rm -f "$BUILD/vigie.zip"
( cd "${VIGIE_HOME}/spark" && python3 -m zipfile -c "$BUILD/vigie.zip" vigie )

ARGS=("$@")
if ! printf '%s\n' "${ARGS[@]+"${ARGS[@]}"}" | grep -q -- '--base'; then
  ARGS+=(--base "$HDFS_BASE")
fi

log "spark-submit (${VIGIE_SPARK_MASTER}) ${ARGS[*]}"
cd "$VIGIE_HOME"
# shellcheck disable=SC2086
spark-submit \
  --master "$VIGIE_SPARK_MASTER" --deploy-mode client \
  --name vigie-dora \
  $SPARK_RESOURCES \
  --conf spark.sql.shuffle.partitions="$SPARK_SHUFFLE_PARTITIONS" \
  --conf spark.ui.showConsoleProgress=false \
  --driver-java-options "-Dlog4j.configurationFile=file:${VIGIE_HOME}/conf/log4j2.properties" \
  --py-files "$BUILD/vigie.zip" \
  spark/vigie_job.py --conf conf/vigie.json "${ARGS[@]}"
