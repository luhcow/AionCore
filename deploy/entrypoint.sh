#!/usr/bin/env bash
set -euo pipefail

DATA_DIR="${AIONUI_DATA_DIR:-/data}"
WORK_DIR="${AIONUI_WORK_DIR:-/workspace}"
LOG_DIR="${AIONUI_LOG_DIR:-${DATA_DIR}/logs}"
BACKEND_PORT="${AIONUI_BACKEND_PORT:-25809}"
PORT="${AIONUI_PORT:-25808}"
LOG_LEVEL="${AIONUI_LOG_LEVEL:-info}"

mkdir -p "${DATA_DIR}" "${LOG_DIR}" "${WORK_DIR}"

# Ensure encryption secret is persisted in SQLite on first run
if ! /opt/aionui/aioncore --data-dir "${DATA_DIR}" secret status 2>/dev/null | grep -q "database (persisted):  present"; then
  if [ -n "${AIONUI_ENCRYPTION_SECRET:-}" ]; then
    printf '%s\n' "${AIONUI_ENCRYPTION_SECRET}" | /opt/aionui/aioncore --data-dir "${DATA_DIR}" secret set --secret-stdin
  else
    /opt/aionui/aioncore --data-dir "${DATA_DIR}" secret generate
  fi
fi

BACKEND_PID=""
PROXY_PID=""

cleanup() {
  local code="${1:-0}"
  if [ -n "${PROXY_PID}" ] && kill -0 "${PROXY_PID}" 2>/dev/null; then
    kill -TERM "${PROXY_PID}" 2>/dev/null || true
    wait "${PROXY_PID}" 2>/dev/null || true
  fi
  if [ -n "${BACKEND_PID}" ] && kill -0 "${BACKEND_PID}" 2>/dev/null; then
    kill -TERM "${BACKEND_PID}" 2>/dev/null || true
    wait "${BACKEND_PID}" 2>/dev/null || true
  fi
  exit "${code}"
}
trap 'cleanup 0' SIGTERM SIGINT

/opt/aionui/aioncore \
  --host 127.0.0.1 \
  --port "${BACKEND_PORT}" \
  --data-dir "${DATA_DIR}" \
  --work-dir "${WORK_DIR}" \
  --log-dir "${LOG_DIR}" \
  --identity-mode webui \
  --log-level "${LOG_LEVEL}" &
BACKEND_PID=$!

READY=0
for _ in $(seq 1 120); do
  if ! kill -0 "${BACKEND_PID}" 2>/dev/null; then
    echo "[entrypoint] aioncore exited prematurely" >&2
    wait "${BACKEND_PID}" || true
    exit 1
  fi
  if curl -fsS "http://127.0.0.1:${BACKEND_PORT}/health" >/dev/null 2>&1; then
    READY=1
    break
  fi
  sleep 0.5
done

if [ "${READY}" -ne 1 ]; then
  echo "[entrypoint] aioncore did not pass /health within 60s" >&2
  cleanup 1
fi

PROXY_ARGS=(
  --static-dir /opt/aionui/static
  --backend-port "${BACKEND_PORT}"
  --port "${PORT}"
)
if [ "${AIONUI_ALLOW_REMOTE:-true}" = "true" ] || [ "${AIONUI_ALLOW_REMOTE:-}" = "1" ]; then
  PROXY_ARGS+=(--remote)
fi

/opt/aionui/aionui-static-proxy "${PROXY_ARGS[@]}" &
PROXY_PID=$!

wait -n "${BACKEND_PID}" "${PROXY_PID}" || STATUS=$?
STATUS="${STATUS:-0}"
echo "[entrypoint] child process exited with status ${STATUS}; stopping pair" >&2
cleanup "${STATUS}"
