#!/bin/bash
# Abort on errors (-e) and unset variables (-u)
set -eu
IFS=$'\n\t'

# Required environment variables
(: "${REPORT_ID?}")
(: "${USER_ID?}")
(: "${API_TOKEN?}")
(: "${UNIT_SYSTEM?}")
(: "${REPORT_TYPE?}")
NO_UI=true

STAGE=${STAGE:-STAGING}
# STAGE belongs to the platform: cybercastor writes the stage of the stack that runs this task, and
# one cybercastor serves both environments, so it is PRODUCTION even for a report created in the
# staging Data Exchange. The record and the files of this report live in the environment that
# created it, and that arrives in REPORTS_STAGE. The runner reads that one first (see
# api.lib.RSReportsAPI resolve_stage) and falls back to STAGE. Print both: the pair is the first
# thing to read when an API lookup misses.
REPORTS_STAGE=${REPORTS_STAGE:-$STAGE}

cat <<'EOF'
 ____                       _
|  _ \ ___ _ __   ___  _ __| |_ ___
| |_) / _ \ '_ \ / _ \| '__| __/ __|
|  _ <  __/ |_) | (_) | |  | |_\__ \
|_| \_\___| .__/ \___/|_|   \__|___/
          |_|
EOF

echo "REPORT_ID: $REPORT_ID"
echo "USER_ID: $USER_ID"
echo "REPORT_TYPE: $REPORT_TYPE"
echo "RSReports STAGE: $REPORTS_STAGE"
echo "Platform STAGE: $STAGE"
echo "Unit System: $UNIT_SYSTEM"
echo "======================  Initial Disk space usage ======================="
df -h

WORK_ROOT="/usr/local/data"
INPUTS_DIR="$WORK_ROOT/inputs"
OUTPUTS_DIR="$WORK_ROOT/output"
PYTHONPATH="/usr/local/rs-reports-gen/src:${PYTHONPATH:-}"

uv sync
source /usr/local/rs-reports-gen/.venv/bin/activate

try() {
  # Everything else is in the runner: it downloads the inputs, builds this
  # report's argv from REPORT_TYPE, runs the report, zips the outputs and
  # uploads them. The per-report shell scripts it replaces are still present
  # until this one has run in staging.
  python -m api.runReport
  if [[ $? != 0 ]]; then return 1; fi

  echo "======================  Final Disk space usage ======================="
  df -h

  # Cleanup
  echo "<<PROCESS COMPLETE>>\n\n"
}

try || {
  # On error, upload logs only. The runner already uploads them for a failure it
  # can catch; this covers a runner that died before it could (a bad import, an
  # out-of-memory kill). The upload is keyed by path, so a repeat is harmless.
  python -m api.uploadOutputs \
    "$OUTPUTS_DIR" \
    --user-id "$USER_ID" \
    --report-id "$REPORT_ID" \
    --stage "$REPORTS_STAGE" \
    --log-only
  # Emergency Cleanup
  echo "<<REPORT PROCESS ENDED WITH AN ERROR>>\n\n"
  exit 1
}
