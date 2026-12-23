#!/usr/bin/env bash
# Launch a parallel sharded backfill on the `forup-massive-ingest` Cloud Run Job.
#
# Example:
#   PROJECT_ID=blankbits ./apps/massive-ingest/deploy/gcp/run_backfill.sh \
#     --start 2020-01-01 --end 2026-12-22 --universes SP500 --tasks 40
#
#   # Multiple indexes (comma- or space-separated) and custom datasets:
#   PROJECT_ID=blankbits ./apps/massive-ingest/deploy/gcp/run_backfill.sh \
#     --start 2024-01-01 --end 2024-12-31 --universes "SP500 NDX" \
#     --datasets "us_stocks_sip/day_aggs_v1 us_stocks_sip/minute_aggs_v1" --tasks 10 --wait

set -euo pipefail

PROJECT_ID="${PROJECT_ID:-blankbits}"
REGION="${REGION:-us-east1}"
JOB_NAME="${JOB_NAME:-forup-massive-ingest}"

START_DATE=""
END_DATE=""
UNIVERSES=""
DATASETS=""
TASKS="1"
WORKERS=""
TASK_TIMEOUT=""
FORCE="false"
DRY_RUN="false"
WAIT_MODE="--async"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --start)
      START_DATE="$2"
      shift 2
      ;;
    --end)
      END_DATE="$2"
      shift 2
      ;;
    --universes)
      UNIVERSES="$2"
      shift 2
      ;;
    --datasets)
      DATASETS="$2"
      shift 2
      ;;
    --tasks)
      TASKS="$2"
      shift 2
      ;;
    --workers)
      WORKERS="$2"
      shift 2
      ;;
    --task-timeout)
      TASK_TIMEOUT="$2"
      shift 2
      ;;
    --force)
      FORCE="true"
      shift
      ;;
    --dry-run)
      DRY_RUN="true"
      shift
      ;;
    --wait)
      WAIT_MODE="--wait"
      shift
      ;;
    --async)
      WAIT_MODE="--async"
      shift
      ;;
    -h|--help)
      sed -n '2,12p' "$0"
      exit 0
      ;;
    *)
      echo "Unknown option: $1" >&2
      exit 2
      ;;
  esac
done

if [[ -z "${START_DATE}" || -z "${END_DATE}" ]]; then
  echo "ERROR: --start YYYY-MM-DD and --end YYYY-MM-DD are required." >&2
  exit 2
fi

ARG_PARTS=("backfill" "--start" "${START_DATE}" "--end" "${END_DATE}")

if [[ -n "${UNIVERSES}" ]]; then
  ARG_PARTS+=("--universes")
  # Allow either comma-separated ("SP500,NDX") or space-separated ("SP500 NDX").
  read -r -a U_ARR <<< "${UNIVERSES//,/ }"
  ARG_PARTS+=("${U_ARR[@]}")
fi

if [[ -n "${DATASETS}" ]]; then
  ARG_PARTS+=("--datasets")
  read -r -a D_ARR <<< "${DATASETS//,/ }"
  ARG_PARTS+=("${D_ARR[@]}")
fi

if [[ -n "${WORKERS}" ]]; then
  ARG_PARTS+=("--workers" "${WORKERS}")
fi

if [[ "${FORCE}" == "true" ]]; then
  ARG_PARTS+=("--force")
fi

if [[ "${DRY_RUN}" == "true" ]]; then
  ARG_PARTS+=("--dry-run")
fi

# Join args with ':' custom delimiter so values with commas are never split by gcloud.
ARGS_JOINED="^:^$(IFS=:; echo "${ARG_PARTS[*]}")"

CMD=(
  gcloud run jobs execute "${JOB_NAME}"
  --project="${PROJECT_ID}"
  --billing-project="${PROJECT_ID}"
  --region="${REGION}"
  --tasks="${TASKS}"
  --args="${ARGS_JOINED}"
  "${WAIT_MODE}"
  --quiet
)

if [[ -n "${TASK_TIMEOUT}" ]]; then
  CMD+=(--task-timeout="${TASK_TIMEOUT}")
fi

echo "==> Executing: ${CMD[*]}"
"${CMD[@]}"
