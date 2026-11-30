#!/usr/bin/env bash
# Step 4: load the batch from the edge node into HDFS and mark it ready with _MANIFEST (written last).
# Usage: load_to_hdfs.sh <batch_id>        (expects edge.env to be sourced)
set -euo pipefail

BATCH_ID=${1:?batch_id required}
SRC="${EDGE_INBOUND_DIR}/${BATCH_ID}"
DST="${HDFS_LANDING_DIR}/${BATCH_ID}"

kinit -kt "${KRB_KEYTAB}" "${KRB_PRINCIPAL}"

shopt -s nullglob
files=("${SRC}"/${FILE_PATTERN})
if (( ${#files[@]} == 0 )); then
  echo "No files in ${SRC}" >&2; exit 1
fi

hdfs dfs -mkdir -p "${DST}"
hdfs dfs -put -f "${files[@]}" "${DST}/"

manifest=$(mktemp)
for f in "${files[@]}"; do basename "$f"; done > "${manifest}"
hdfs dfs -put -f "${manifest}" "${DST}/_MANIFEST"
rm -f "${manifest}"

echo "Loaded ${#files[@]} file(s) to ${DST}"
