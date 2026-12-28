#!/usr/bin/env bash
# Deploy `forup-derived-market-data` Cloud Run Jobs:
# - `forup-derived-market-data` (8 vCPU / 16Gi, `--parallelism=20`) for bars/rollups & full runs
# - `forup-derived-market-data-lite` (4 vCPU / 8Gi, `--parallelism=20`) for benchmark/baselines/validate
# Reads `massive/` and `refdata/` read-only from GCS and writes `derived/` idempotently.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
APP_DIR="$(cd "${SCRIPT_DIR}/../.." && pwd)"
REPO_ROOT="$(cd "${APP_DIR}/../.." && pwd)"

PROJECT_ID="${PROJECT_ID:-blankbits}"
REGION="${REGION:-us-east1}"
BUCKET_NAME="${BUCKET_NAME:-${PROJECT_ID}-forup-market-data}"
AR_REPO="${AR_REPO:-forup}"
JOB_NAME="${JOB_NAME:-forup-derived-market-data}"
SA_NAME="${SA_NAME:-forup-derived-market-data}"
SA_EMAIL="${SA_NAME}@${PROJECT_ID}.iam.gserviceaccount.com"
IMAGE_TAG="${IMAGE_TAG:-$(git -C "${REPO_ROOT}" rev-parse --short HEAD)}"
IMAGE="${REGION}-docker.pkg.dev/${PROJECT_ID}/${AR_REPO}/derived-market-data:${IMAGE_TAG}"

JOB_MEMORY="${JOB_MEMORY:-16Gi}"
JOB_CPU="${JOB_CPU:-8}"
JOB_TIMEOUT="${JOB_TIMEOUT:-3600s}"
JOB_PARALLELISM="${JOB_PARALLELISM:-20}"
DUCKDB_MEMORY_LIMIT="${DUCKDB_MEMORY_LIMIT:-8GB}"

LITE_JOB_NAME="${LITE_JOB_NAME:-${JOB_NAME}-lite}"
LITE_JOB_MEMORY="${LITE_JOB_MEMORY:-8Gi}"
LITE_JOB_CPU="${LITE_JOB_CPU:-4}"
LITE_DUCKDB_MEMORY_LIMIT="${LITE_DUCKDB_MEMORY_LIMIT:-4GB}"

echo "==> 1. Build and push container image via Cloud Build: ${IMAGE}"
CLOUDSDK_CORE_INTERACTIVE_UX_STYLE=OFF gcloud builds submit "${REPO_ROOT}" \
  --config="${APP_DIR}/cloudbuild.deploy.yaml" \
  --substitutions="_IMAGE=${IMAGE}" \
  --project="${PROJECT_ID}" \
  --billing-project="${PROJECT_ID}" \
  --region="${REGION}" \
  --default-buckets-behavior="regional-user-owned-bucket" \
  --quiet

echo "==> 2. Deploy Cloud Run Job (bars / full): ${JOB_NAME} (${JOB_CPU} vCPU / ${JOB_MEMORY})"
CLOUDSDK_CORE_INTERACTIVE_UX_STYLE=OFF gcloud run jobs deploy "${JOB_NAME}" \
  --project="${PROJECT_ID}" \
  --billing-project="${PROJECT_ID}" \
  --region="${REGION}" \
  --image="${IMAGE}" \
  --service-account="${SA_EMAIL}" \
  --cpu="${JOB_CPU}" \
  --memory="${JOB_MEMORY}" \
  --task-timeout="${JOB_TIMEOUT}" \
  --max-retries=1 \
  --parallelism="${JOB_PARALLELISM}" \
  --set-env-vars="FORUP_STORAGE_URI=gs://${BUCKET_NAME},FORUP_UNIVERSE_ID=SP500,FORUP_DUCKDB_MEMORY_LIMIT=${DUCKDB_MEMORY_LIMIT},FORUP_DUCKDB_THREADS=${JOB_CPU}" \
  --quiet

echo "==> 3. Deploy Cloud Run Job (benchmark/baselines/validate): ${LITE_JOB_NAME} (${LITE_JOB_CPU} vCPU / ${LITE_JOB_MEMORY})"
CLOUDSDK_CORE_INTERACTIVE_UX_STYLE=OFF gcloud run jobs deploy "${LITE_JOB_NAME}" \
  --project="${PROJECT_ID}" \
  --billing-project="${PROJECT_ID}" \
  --region="${REGION}" \
  --image="${IMAGE}" \
  --service-account="${SA_EMAIL}" \
  --cpu="${LITE_JOB_CPU}" \
  --memory="${LITE_JOB_MEMORY}" \
  --task-timeout="${JOB_TIMEOUT}" \
  --max-retries=1 \
  --parallelism="${JOB_PARALLELISM}" \
  --set-env-vars="FORUP_STORAGE_URI=gs://${BUCKET_NAME},FORUP_UNIVERSE_ID=SP500,FORUP_DUCKDB_MEMORY_LIMIT=${LITE_DUCKDB_MEMORY_LIMIT},FORUP_DUCKDB_THREADS=${LITE_JOB_CPU}" \
  --quiet

echo "Deployed ${JOB_NAME} and ${LITE_JOB_NAME} (${IMAGE})."
echo "Example executions:"
echo "  # Bars + daily rollups (8 vCPU / 16Gi)"
echo "  gcloud run jobs execute ${JOB_NAME} --project=${PROJECT_ID} --billing-project=${PROJECT_ID} --region=${REGION} --tasks=20 \\"
echo "    --args=build-bars,--start,2024-01-02,--end,2024-12-31 --quiet"
echo "  # Benchmark + session levels (4 vCPU / 8Gi)"
echo "  gcloud run jobs execute ${LITE_JOB_NAME} --project=${PROJECT_ID} --billing-project=${PROJECT_ID} --region=${REGION} --tasks=20 \\"
echo "    --args=run,--start,2024-01-02,--end,2024-12-31,--stages,benchmark,baselines --quiet"
echo "  # Smoke-test validation (2024-06-13..2024-06-14)"
echo "  gcloud run jobs execute ${LITE_JOB_NAME} --project=${PROJECT_ID} --billing-project=${PROJECT_ID} --region=${REGION} --tasks=1 \\"
echo "    --args=validate,--start,2024-06-13,--end,2024-06-14 --wait --quiet"
