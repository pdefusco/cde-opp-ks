#!/usr/bin/env bash
# Step 2: pull the staged CSVs from the Windows server onto the edge node.   TBD-WIN-CONN
# Usage: win_to_edge.sh <batch_id>        (expects edge.env to be sourced)
# Contract: stdout = one transferred file name per line (Airflow uses it to drive the Windows cleanup);
#           all logging goes to stderr.
set -euo pipefail

BATCH_ID=${1:?batch_id required}
DEST="${EDGE_INBOUND_DIR}/${BATCH_ID}"
mkdir -p "${DEST}"

case "${PULL_METHOD}" in
  smb)
    echo "Pulling //${WIN_HOST}/${WIN_SHARE}/${WIN_STAGING_SUBDIR}/${FILE_PATTERN} -> ${DEST}" >&2
    smbclient "//${WIN_HOST}/${WIN_SHARE}" -A "${SMB_AUTH_FILE}" \
      -c "cd ${WIN_STAGING_SUBDIR}; lcd ${DEST}; prompt OFF; mget ${FILE_PATTERN}" >&2
    ;;
  scp)
    echo "Pulling ${WIN_SCP_USER}@${WIN_HOST}:${WIN_SCP_STAGING}/${FILE_PATTERN} -> ${DEST}" >&2
    scp -q -o BatchMode=yes "${WIN_SCP_USER}@${WIN_HOST}:${WIN_SCP_STAGING}/${FILE_PATTERN}" "${DEST}/" >&2 || {
      # scp exits non-zero when the glob matches nothing; treat an empty staging folder as "no files"
      echo "scp returned $? (empty staging folder?)" >&2
    }
    ;;
  *)
    echo "Unknown PULL_METHOD=${PULL_METHOD}" >&2; exit 2 ;;
esac

# Only report files that actually arrived and are non-empty.
find "${DEST}" -maxdepth 1 -type f -name "${FILE_PATTERN}" -size +0 -printf '%f\n' | sort
