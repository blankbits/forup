#!/usr/bin/env bash
# Deploy `forup-backtest-engine` Cloud Run Job (4 vCPU / 8Gi) and optionally the
# read-only, scale-to-zero Ledger Web UX Cloud Run Service (`forup-be.cloud.run`).

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
APP_DIR="$(cd "${SCRIPT_DIR}/../.." && pwd)"
REPO_ROOT="$(cd "${APP_DIR}/../.." && pwd)"

PROJECT_ID="${PROJECT_ID:-blankbits}"
REGION="${REGION:-us-east1}"
BUCKET_NAME="${BUCKET_NAME:-${PROJECT_ID}-forup-market-data}"
AR_REPO="${AR_REPO:-forup}"
JOB_NAME="${JOB_NAME:-forup-backtest-engine}"
SERVICE_NAME="${SERVICE_NAME:-backtest-engine}"
DOMAIN="${DOMAIN:-forup-be.cloud.run}"
SA_NAME="${SA_NAME:-forup-backtest-engine}"
SA_EMAIL="${SA_NAME}@${PROJECT_ID}.iam.gserviceaccount.com"
TAG="${IMAGE_TAG:-$(git -C "${REPO_ROOT}" rev-parse --short HEAD)}"
IMAGE="${REGION}-docker.pkg.dev/${PROJECT_ID}/${AR_REPO}/backtest-engine:${TAG}"

JOB_MEMORY="${JOB_MEMORY:-8Gi}"
JOB_CPU="${JOB_CPU:-4}"
JOB_TIMEOUT="${JOB_TIMEOUT:-3600s}"
DUCKDB_MEMORY_LIMIT="${DUCKDB_MEMORY_LIMIT:-8GB}"
DEPLOY_WEB="${DEPLOY_WEB:-true}"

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
  --set-env-vars="FORUP_STORAGE_URI=gs://${BUCKET_NAME},FORUP_UNIVERSE_ID=SP500,FORUP_DUCKDB_MEMORY_LIMIT=${DUCKDB_MEMORY_LIMIT},FORUP_DUCKDB_THREADS=${JOB_CPU}" \
  --quiet

if [[ "${DEPLOY_WEB}" == "true" ]]; then
  echo "==> 3. Deploy read-only Ledger Web UX Cloud Run Service: ${SERVICE_NAME} (${DOMAIN})"
  CLOUDSDK_CORE_INTERACTIVE_UX_STYLE=OFF gcloud alpha run deploy "${SERVICE_NAME}" \
    --project="${PROJECT_ID}" \
    --billing-project="${PROJECT_ID}" \
    --region="${REGION}" \
    --image="${IMAGE}" \
    --command=backtest-engine \
    --args="serve,--host,0.0.0.0,--port,8080" \
    --service-account="${SA_EMAIL}" \
    --cpu=1 \
    --memory=1Gi \
    --min-instances=0 \
    --allow-unauthenticated \
    --labels=managed-by=antigravity \
    --domain="${DOMAIN}" \
    --set-env-vars="FORUP_STORAGE_URI=gs://${BUCKET_NAME},FORUP_UNIVERSE_ID=SP500" \
    --quiet
fi

echo "Done. Image: ${IMAGE}"
