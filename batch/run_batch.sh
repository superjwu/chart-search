#!/usr/bin/env bash
# Batch + serving layers, on the EMR primary from ~/jiaxuanwu/shazam:  bash batch/run_batch.sh [steps]
# raw zone -> ORC batch views (+ Hive tables) -> serving views -> HBase. Default: every step in order.
source ~/.bash_profile >/dev/null 2>&1 || true # before set -u: the profile isn't -u clean
set -eu
cd "$(dirname "$0")/.."

# spark-submit one job class, hiding Spark's INFO/WARN chatter; fails the script if the job fails
job() {
  spark-submit --master yarn --deploy-mode client --driver-memory 4g --class "edu.uchicago.jiaxuanwu.shazam.$1" \
    jars/uber-shazam-batch-1.0-SNAPSHOT.jar 2>&1 | grep -vE ' (INFO|WARN) |^\s+at '
  return "${PIPESTATUS[0]}"
}
hql() { beeline -u jdbc:hive2://localhost:10000 -n hadoop --silent=true -f "$1"; }

for step in ${*:-daily minute hive batch ml load}; do
  echo "== $(date -u +%FT%TZ) $step"
  case $step in
    daily)  job IngestDaily ;;
    minute) job IngestMinute ;; # history backfill + the speed layer's archive
    hive)   hql hql/batch_tables.hql ;;
    batch)  job Batch ;;
    ml)     job ShapeML ;;
    load)   # bucket keys can change between builds, so empty the index first
            echo "truncate_preserve 'jiaxuanwu_shazam_lsh'" | hbase shell -n
            hql hql/load_hbase.hql ;;
  esac
done
echo "== $(date -u +%FT%TZ) done"
