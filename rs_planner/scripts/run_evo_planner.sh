#!/usr/bin/env bash
# Start the standalone planner. The engines and the Router are already running; this script starts
# the optional trace server (needed for clock probes even in observation mode, where --root may be
# empty), clears the previous run's exclusive product files, and runs `control` in the foreground.
#
# Required: a generated planner_args.json. See docs/03-runbook.md.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RUN_DIR="${EVO_RUN_DIR:-/tmp/evo-planner/run}"
CONFIG="${EVO_CONFIG:-${RUN_DIR}/planner_args.json}"
PYTHON="${EVO_PYTHON:-python3}"

if [[ ! -f "${CONFIG}" ]]; then
  echo "missing planner args: ${CONFIG}; run scripts/gen_planner_args.py first" >&2
  exit 2
fi
if [[ ! -f "${RUN_DIR}/planner_args.json" ]]; then
  cp "${CONFIG}" "${RUN_DIR}/planner_args.json"
fi

TOKEN_FILE="${EVO_TOKEN_FILE:-}"
if [[ -z "${TOKEN_FILE}" ]]; then
  TOKEN_FILE="$( "${PYTHON}" -c 'import json,sys; print(json.load(open(sys.argv[1]))["role_control_token_file"])' "${CONFIG}" )"
fi
if [[ ! -r "${TOKEN_FILE}" ]]; then
  echo "role-control token is not readable: ${TOKEN_FILE}" >&2
  exit 2
fi

if [[ "${EVO_KEEP_PRODUCTS:-0}" != "1" ]]; then
  rm -f "${RUN_DIR}/role-decisions.jsonl" "${RUN_DIR}/role-observations.jsonl" \
        "${RUN_DIR}/load-observations.jsonl" "${RUN_DIR}/restore-observations.jsonl" \
        "${RUN_DIR}/role-state.json" "${RUN_DIR}/role-controller-ready.json" \
        "${RUN_DIR}/PLANNER_FAILED" "${RUN_DIR}/calibration/report.json" \
        "${RUN_DIR}/calibration/snapshot-manifest.json" "${RUN_DIR}/calibration/fit.log"
fi

TRACE_PID=""
if [[ -n "${EVO_TRACE_ROOT:-}" ]]; then
  "${PYTHON}" -m evo_planner serve-traces --root "${EVO_TRACE_ROOT}" \
    --port "${EVO_TRACE_PORT:-9412}" &
  TRACE_PID=$!
  trap '[[ -n "${TRACE_PID}" ]] && kill "${TRACE_PID}" 2>/dev/null || true' EXIT
fi

cd "${ROOT}"
"${PYTHON}" -m evo_planner control --config "${CONFIG}"