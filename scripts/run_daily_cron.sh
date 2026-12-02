#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="/home/antigravity/AAA"
LOG_DIR="${ROOT_DIR}/data/logs"
LOG_FILE="${LOG_DIR}/daily_update.log"
LOCK_FILE="${LOG_DIR}/daily_update.lock"
PYTHON_BIN="$(command -v python3 || echo /usr/bin/python3)"

mkdir -p "${LOG_DIR}"

exec 9>"${LOCK_FILE}"
if ! flock -n 9; then
  echo "[$(TZ=Asia/Shanghai date '+%Y-%m-%d %H:%M:%S CST')] [cron] SKIP: already running" >> "${LOG_FILE}"
  exit 0
fi

if OUTPUT="$("${PYTHON_BIN}" "${ROOT_DIR}/scripts/daily_update.py" --snapshot 2>&1)"; then
  SUMMARY="$(printf '%s' "${OUTPUT}" | "${PYTHON_BIN}" -c '
import sys, json
d = json.load(sys.stdin)
s = d.get("summary", {})
tv = s.get("totalValueCny")
dp = s.get("dayPnlCny")
dr = s.get("dayReturnPct")
fx = d.get("fxHkdToCny")
upd = d.get("updatedHoldings")
errs = len(d.get("errors", []))
print(f"OK total=¥{tv} dayPnl={dp} ({dr}%) fx={fx} updated={upd} errors={errs}")
')"
  echo "[$(TZ=Asia/Shanghai date '+%Y-%m-%d %H:%M:%S CST')] [daily_cron] ${SUMMARY}" >> "${LOG_FILE}"
else
  echo "[$(TZ=Asia/Shanghai date '+%Y-%m-%d %H:%M:%S CST')] [daily_cron] ERROR: ${OUTPUT}" >> "${LOG_FILE}"
  exit 1
fi

tail -n 500 "${LOG_FILE}" > "${LOG_FILE}.tmp" && mv "${LOG_FILE}.tmp" "${LOG_FILE}"
