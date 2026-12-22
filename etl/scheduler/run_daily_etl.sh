#!/usr/bin/env bash
# T6 每日 ETL 幂等调度脚本（Shell 闸门编排）
# 流程：INGEST（Mage）→ ODS_TO_DWD（Mage）→ QUALITY_GATE（Exit 0/2）→ DWD_TO_ADS（ADS 发布）
# 退出码：0 成功（PASS/WARN 放行并完成 ADS 发布）；2 质量门禁 BLOCK（中止 DWD_TO_ADS 并触发 RCA Webhook）；1 上游/执行失败
#
# 用法：
#   ./etl/scheduler/run_daily_etl.sh [YYYY-MM-DD]      # 省略 dt 默认取 DWD 最新分区
# 幂等：同一 dt 重复执行覆盖重写目标分区与规则结果（gate run_id 唯一标识每次校验）；
# 重试：INGEST / ODS_TO_DWD 阶段失败自动重试（默认 3 次）；QUALITY_GATE 决策不重试。
# 常用环境变量（宿主机/容器内测试用）：
#   DATA_ROOT=/tmp/t6_sandbox  SKIP_INGEST=1  SKIP_DWD=1  DRILL=1  STATS_DIR=/tmp/t6_runs
#   RULES_FILE=...  GATE_SOURCE_PROVIDER=auto|mssql|ods  RCA_WEBHOOK_URL=http://ai-rca-service:8000/api/rca/analyze
set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="${PROJECT_ROOT:-$(cd "$SCRIPT_DIR/../.." && pwd)}"
cd "$PROJECT_ROOT"

PYTHON_BIN="${PYTHON_BIN:-python}"
MAGE_PROJECT="${MAGE_PROJECT:-mage_project}"
RULES_FILE="${RULES_FILE:-$PROJECT_ROOT/etl/quality/rules.yaml}"
STATS_DIR="${STATS_DIR:-$PROJECT_ROOT/logs}"
if [ -z "${DATA_ROOT:-}" ]; then
  if [ -n "${DQ_DATA_ROOT:-}" ]; then DATA_ROOT="$DQ_DATA_ROOT"
  elif [ -n "${ODS_ROOT:-}" ]; then DATA_ROOT="$(dirname "$ODS_ROOT")"
  else DATA_ROOT="/data/hdfs_warehouse"; fi
fi
MAX_RETRIES="${MAX_RETRIES:-3}"
RETRY_SLEEP_SEC="${RETRY_SLEEP_SEC:-2}"
GATE_SOURCE_PROVIDER="${GATE_SOURCE_PROVIDER:-auto}"
DRILL="${DRILL:-0}"
SKIP_INGEST="${SKIP_INGEST:-0}"
SKIP_DWD="${SKIP_DWD:-0}"
RCA_WEBHOOK_URL="${RCA_WEBHOOK_URL:-http://ai-rca-service:8000/api/rca/analyze}"
LOG_DIR="${LOG_DIR:-$STATS_DIR}"

if [ -n "${1:-}" ] && [ "$1" != "-h" ] && [ "$1" != "--help" ]; then
  DT="$1"
else
  if [ "${1:-}" = "-h" ] || [ "${1:-}" = "--help" ]; then
    sed -n '2,15p' "${BASH_SOURCE[0]}"
    exit 0
  fi
  DT="$(ls -1 "$DATA_ROOT/dwd/dwd_order_wide" 2>/dev/null | grep '^dt=' | sed 's/^dt=//' | sort | tail -1)"
fi
if ! [[ "$DT" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]]; then
  echo "[run_daily_etl][ERROR] 无效 dt='${DT}'（需要 YYYY-MM-DD）" >&2
  exit 1
fi

mkdir -p "$LOG_DIR" "$STATS_DIR"
RUN_STAMP="$(date +%Y%m%d%H%M%S)"
GATE_STATS_FILE="${GATE_STATS_FILE:-$STATS_DIR/t6_dq_daily_${DT}.json}"
log() { echo "[run_daily_etl][$(date +%H:%M:%S)] $*"; }

drill_flag() { if [ "$DRILL" = "1" ]; then echo "--drill"; fi; }
json_escape() { echo "$1" | sed 's/\\/\\\\/g; s/"/\\"/g'; }

run_with_retry() {
  local desc="$1"; shift
  local attempt rc
  for attempt in $(seq 1 "$MAX_RETRIES"); do
    log "START ${desc} (attempt ${attempt}/${MAX_RETRIES})"
    "$@"
    rc=$?
    if [ "$rc" -eq 0 ]; then
      log "OK    ${desc}"
      return 0
    fi
    log "FAIL  ${desc} rc=${rc} (attempt ${attempt}/${MAX_RETRIES})"
    if [ "$attempt" -lt "$MAX_RETRIES" ]; then sleep "$RETRY_SLEEP_SEC"; fi
  done
  return "${rc:-1}"
}

trigger_rca_webhook() {
  local payload="{\"table\":\"dwd_order_wide\",\"dt\":\"${DT}\",\"force_fallback\":false}"
  if command -v curl >/dev/null 2>&1; then
    (curl -sS -m 3 -X POST -H 'Content-Type: application/json' -d "$payload" "$RCA_WEBHOOK_URL" \
      >/dev/null 2>&1 || true) &
    log "RCA webhook 已异步触发（失败不影响阻断结论）: POST ${RCA_WEBHOOK_URL}"
  else
    log "curl 不可用，跳过 RCA webhook（不阻塞阻断流程）"
  fi
}

# ---------- Stage 1: INGEST（Mage，mode=dt 幂等覆盖目标分区） ----------
if [ "$SKIP_INGEST" != "1" ]; then
  RV_INGEST="$(printf '{"mode":"dt","dt":"%s"}' "$(json_escape "$DT")")"
  run_with_retry "INGEST dt=${DT}" \
    mage run "$MAGE_PROJECT" multi_source_ods_loader --runtime-vars "$RV_INGEST" \
    > "$LOG_DIR/run_daily_${RUN_STAMP}_ingest.log" 2>&1
  if [ $? -ne 0 ]; then
    log "ERROR INGEST 阶段重试 ${MAX_RETRIES} 次仍失败，终止"
    exit 1
  fi
fi

# ---------- Stage 2: ODS_TO_DWD（Mage，mode=dt 仅重写目标分区） ----------
if [ "$SKIP_DWD" != "1" ]; then
  RV_DWD="$(printf '{"mode":"dt","dt":"%s"}' "$(json_escape "$DT")")"
  run_with_retry "ODS_TO_DWD dt=${DT}" \
    mage run "$MAGE_PROJECT" ods_to_dwd_builder --runtime-vars "$RV_DWD" \
    > "$LOG_DIR/run_daily_${RUN_STAMP}_dwd.log" 2>&1
  if [ $? -ne 0 ]; then
    log "ERROR ODS_TO_DWD 阶段重试 ${MAX_RETRIES} 次仍失败，终止"
    exit 1
  fi
fi

# ---------- Stage 3: QUALITY_GATE（Exit 2 → 阻断 DWD_TO_ADS） ----------
GATE_CMD=("$PYTHON_BIN" -m etl.quality.quality_gate --mode dt --dt "$DT" --data-root "$DATA_ROOT"
  --rules-file "$RULES_FILE" --stats-file "$GATE_STATS_FILE" --source-provider "$GATE_SOURCE_PROVIDER")
if [ "$DRILL" = "1" ]; then GATE_CMD+=(--drill); fi
log "START QUALITY_GATE dt=${DT} data_root=${DATA_ROOT}"
"${GATE_CMD[@]}"
GATE_RC=$?
log "QUALITY_GATE rc=${GATE_RC} stats=${GATE_STATS_FILE}"
if [ "$GATE_RC" -eq 2 ]; then
  log "BLOCK 质量门禁返回 Exit Code 2：中止 DWD_TO_ADS 阶段（ADS 不发布），告警已写入 gov_etl_runs(status=BLOCKED)"
  trigger_rca_webhook
  exit 2
elif [ "$GATE_RC" -ne 0 ]; then
  log "ERROR QUALITY_GATE 执行异常 rc=${GATE_RC}，终止"
  exit 1
fi

# ---------- Stage 4: DWD_TO_ADS（ADS 发布，门禁已放行） ----------
PUBLISH_CMD=("$PYTHON_BIN" -m etl.quality.ads_publish --data-root "$DATA_ROOT" --dt "$DT" --mode dt
  --gate-stats-file "$GATE_STATS_FILE")
if [ "$DRILL" = "1" ]; then PUBLISH_CMD+=(--drill); fi
log "START DWD_TO_ADS dt=${DT}"
"${PUBLISH_CMD[@]}"
PUBLISH_RC=$?
if [ "$PUBLISH_RC" -ne 0 ]; then
  log "ERROR DWD_TO_ADS 发布失败 rc=${PUBLISH_RC}"
  exit 1
fi
log "DONE dt=${DT} gate_rc=${GATE_RC} publish_rc=0"
exit 0