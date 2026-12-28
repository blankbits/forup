#!/usr/bin/env bash
# Deploy `forup-signals` Cloud Run Job (4 vCPU / 8Gi, `--parallelism=20`).
# Reads `derived/bars`, `derived/rollups`, `derived/baselines`, `massive/`, and `refdata/`
# strictly read-only from GCS and writes `signals/` idempotently.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
APP_DIR="$(cd "${SCRIPT_DIR}/../.." && pwd)"
REPO_ROOT="$(cd "${APP_DIR}/../.." && pwd)"

PROJECT_ID="${PROJECT_ID:-blankbits}"
REGION="${REGION:-us-east1}"
BUCKET_NAME="${BUCKET_NAME:-${PROJECT_ID}-forup-market-data}"
AR_REPO="${AR_REPO:-forup}"
JOB_NAME="${JOB_NAME:-forup-signals}"
SA_NAME="${SA_NAME:-forup-massive-ingest}"
SA_EMAIL="${SA_NAME}@${PROJECT_ID}.iam.gserviceaccount.com"
IMAGE_TAG="${IMAGE_TAG:-$(git -C "${REPO_ROOT}" rev-parse --short HEAD)}"
IMAGE="${REGION}-docker.pkg.dev/${PROJECT_ID}/${AR_REPO}/signals:${IMAGE_TAG}"

JOB_MEMORY="${JOB_MEMORY:-8Gi}"
JOB_CPU="${JOB_CPU:-4}"
JOB_TIMEOUT="${JOB_TIMEOUT:-3600s}"
JOB_PARALLELISM="${JOB_PARALLELISM:-20}"
DUCKDB_MEMORY_LIMIT="${DUCKDB_MEMORY_LIMIT:-4GB}"

echo "==> 1. Build and push container image via Cloud Build: ${IMAGE}"
CLOUDSDK_CORE_INTERACTIVE_UX_STYLE=OFF gcloud builds submit "${REPO_ROOT}" \
  --config="${APP_DIR}/cloudbuild.deploy.yaml" \
  --substitutions="_IMAGE=${IMAGE}" \
  --project="${PROJECT_ID}" \
  --billing-project="${PROJECT_ID}" \
  --region="${REGION}" \
  --default-buckets-behavior="regional-user-owned-bucket" \
  --quiet

echo "==> 2. Deploy Cloud Run Job: ${JOB_NAME} (${JOB_CPU} vCPU / ${JOB_MEMORY})"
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

echo "Deployed ${JOB_NAME} (${IMAGE})."
echo "Example executions (2024 sample):"
echo "  # Run all built-in signal detectors on 2024-06-13..2024-06-14 (dry-run):"
echo "  gcloud run jobs execute ${JOB_NAME} --project=${PROJECT_ID} --billing-project=${PROJECT_ID} --region=${REGION} --tasks=1 --wait \\"
echo "    --args=run,--dry-run,--start,2024-06-13,--end,2024-06-14 --quiet"
echo "  # Validate built signal outputs on 2024-06-13..2024-06-14:"
echo "  gcloud run jobs execute ${JOB_NAME} --project=${PROJECT_ID} --billing-project=${PROJECT_ID} --region=${REGION} --tasks=1 --wait \\"
echo "    --args=validate,--start,2024-06-13,--end,2024-06-14 --quiet"
