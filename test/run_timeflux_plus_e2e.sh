#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
RESULT_DIR="${SCRIPT_DIR}/results"

GSQL_BIN="${GSQL:-gsql}"
PGHOST_ARG=()
PGPORT_ARG=()
PGDATABASE_ARG=()
ROWS="${ROWS:-20000}"
DEVICES="${DEVICES:-128}"

if [[ -n "${PGHOST:-}" ]]; then
    PGHOST_ARG=(-h "${PGHOST}")
fi
if [[ -n "${PGPORT:-}" ]]; then
    PGPORT_ARG=(-p "${PGPORT}")
elif [[ $# -ge 1 && -n "${1:-}" ]]; then
    PGPORT_ARG=(-p "$1")
fi
if [[ -n "${PGDATABASE:-}" ]]; then
    PGDATABASE_ARG=(-d "${PGDATABASE}")
elif [[ $# -ge 2 && -n "${2:-}" ]]; then
    PGDATABASE_ARG=(-d "$2")
else
    PGDATABASE_ARG=(-d postgres)
fi

mkdir -p "${RESULT_DIR}"
LOG_FILE="${RESULT_DIR}/timeflux_plus_e2e_$(date +%Y%m%d_%H%M%S).log"
SUMMARY_FILE="${LOG_FILE%.log}.json"

cat <<EOF
TimeFlux+ E2E benchmark
  root      : ${ROOT_DIR}
  sql       : ${SCRIPT_DIR}/timeflux_plus_e2e.sql
  log       : ${LOG_FILE}
  rows      : ${ROWS}
  devices   : ${DEVICES}
  gsql      : ${GSQL_BIN}

Environment overrides:
  GSQL=/path/to/gsql
  PGHOST=/path/to/socket_or_host
  PGPORT=port
  PGDATABASE=database
  ROWS=number_of_rows
  DEVICES=number_of_devices
EOF

set +e
"${GSQL_BIN}" -X \
    "${PGHOST_ARG[@]}" \
    "${PGPORT_ARG[@]}" \
    "${PGDATABASE_ARG[@]}" \
    -v ON_ERROR_STOP=1 \
    -v rows="${ROWS}" \
    -v devices="${DEVICES}" \
    -f "${SCRIPT_DIR}/timeflux_plus_e2e.sql" \
    2>&1 | tee "${LOG_FILE}"
GSQL_STATUS=${PIPESTATUS[0]}
set -e

if [[ ${GSQL_STATUS} -ne 0 ]]; then
    cat >"${SUMMARY_FILE}" <<EOF
{"status":"FAIL","reason":"gsql exited with ${GSQL_STATUS}","rows":${ROWS},"devices":${DEVICES},"log":"${LOG_FILE}"}
EOF
    echo "TimeFlux+ E2E failed: gsql exited with ${GSQL_STATUS}. Full log: ${LOG_FILE}" >&2
    exit "${GSQL_STATUS}"
fi

if grep -E 'attempt to redefine parameter "timeflux\.|cannot create WAL segment /tfwal_|cannot open WAL segment /tfwal_|cannot create WAL directory /timeflux_wal' "${LOG_FILE}" >/dev/null; then
    cat >"${SUMMARY_FILE}" <<EOF
{"status":"FAIL","reason":"fatal TimeFlux initialization or WAL warning","rows":${ROWS},"devices":${DEVICES},"log":"${LOG_FILE}"}
EOF
    echo "TimeFlux+ E2E failed: fatal TimeFlux+ initialization/WAL warning found in ${LOG_FILE}" >&2
    exit 1
fi

if grep -E 'TimeFlux\+ (correctness checks|component checks|flush/WAL metrics|plan checks|performance thresholds|performance/correctness metrics incomplete) failed' "${LOG_FILE}" >/dev/null; then
    cat >"${SUMMARY_FILE}" <<EOF
{"status":"FAIL","reason":"SQL gate reported failure","rows":${ROWS},"devices":${DEVICES},"log":"${LOG_FILE}"}
EOF
    echo "TimeFlux+ E2E failed: SQL gate reported failure. Full log: ${LOG_FILE}" >&2
    exit 1
fi

METRICS_JSON="$("${GSQL_BIN}" -X \
    "${PGHOST_ARG[@]}" \
    "${PGPORT_ARG[@]}" \
    "${PGDATABASE_ARG[@]}" \
    -At -c "SELECT coalesce(string_agg('{\"metric_name\":\"' || metric_name || '\",\"native_ms\":' || coalesce(native_ms::text, 'null') || ',\"plugin_ms\":' || coalesce(plugin_ms::text, 'null') || ',\"plugin_over_native\":' || coalesce(plugin_over_native::text, 'null') || ',\"native_rows\":' || coalesce(native_rows::text, 'null') || ',\"plugin_rows\":' || coalesce(plugin_rows::text, 'null') || ',\"same_result\":' || CASE WHEN same_result IS TRUE THEN 'true' WHEN same_result IS FALSE THEN 'false' ELSE 'null' END || '}', ',' ORDER BY metric_name), '') FROM tfp_test.perf_metrics")"

THRESHOLDS_JSON="$("${GSQL_BIN}" -X \
    "${PGHOST_ARG[@]}" \
    "${PGPORT_ARG[@]}" \
    "${PGDATABASE_ARG[@]}" \
    -At -c "SELECT coalesce(string_agg('{\"metric_name\":\"' || metric_name || '\",\"observed_ratio\":' || coalesce(observed_ratio::text, 'null') || ',\"max_ratio\":' || coalesce(max_ratio::text, 'null') || ',\"status\":\"' || status || '\",\"details\":\"' || replace(details, '\"', '\\\"') || '\"}', ',' ORDER BY metric_name), '') FROM tfp_test.perf_thresholds")"

cat >"${SUMMARY_FILE}" <<EOF
{"status":"PASS","rows":${ROWS},"devices":${DEVICES},"log":"${LOG_FILE}","metrics":[${METRICS_JSON}],"thresholds":[${THRESHOLDS_JSON}]}
EOF

echo
echo "TimeFlux+ E2E benchmark completed. Full log: ${LOG_FILE}"
echo "JSON summary: ${SUMMARY_FILE}"
