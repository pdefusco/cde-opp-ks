#!/usr/bin/env bash
# End of run: drop the local copy and archive the HDFS landing dir if step 5 didn't already
# (the Spark engine archives on its own; the edge python engine does not). Safe to re-run.
# Usage: housekeeping.sh <batch_id>        (expects edge.env to be sourced)
set -euo pipefail

BATCH_ID=${1:?batch_id required}

rm -rf "${EDGE_INBOUND_DIR:?}/${BATCH_ID}"

kinit -kt "${KRB_KEYTAB}" "${KRB_PRINCIPAL}"
if hdfs dfs -test -d "${HDFS_LANDING_DIR}/${BATCH_ID}"; then
  hdfs dfs -mkdir -p "${HDFS_ARCHIVE_DIR}"
  hdfs dfs -mv "${HDFS_LANDING_DIR}/${BATCH_ID}" "${HDFS_ARCHIVE_DIR}/"
  echo "Archived ${HDFS_LANDING_DIR}/${BATCH_ID} -> ${HDFS_ARCHIVE_DIR}/"
fi
