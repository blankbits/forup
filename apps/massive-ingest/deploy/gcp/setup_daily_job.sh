#!/usr/bin/env bash
# Deploy `forup-massive-ingest` Cloud Run Job (8 vCPU / 32Gi, sized for raw trades + quotes)
# and the `massive-ingest` Web UX Cloud Run Service (`forup-mi.cloud.run`).
#
# By default, this script does NOT enable Cloud Scheduler or create a cron trigger.
# When you are ready for daily scheduled runs, run:
#   ./apps/massive-ingest/deploy/gcp/enable_daily_schedule.sh

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
APP_DIR="$(cd "${SCRIPT_DIR}/../.." && pwd)"
METADATA_DIR="$(cd "${APP_DIR}/../market-metadata" && pwd)"

PROJECT_ID="${PROJECT_ID:?Set PROJECT_ID (e.g. export PROJECT_ID=blankbits)}"
REGION="${REGION:-us-east1}"
BUCKET_NAME="${BUCKET_NAME:-${PROJECT_ID}-forup-market-data}"
AR_REPO="${AR_REPO:-forup}"
JOB_NAME="${JOB_NAME:-forup-massive-ingest}"
SERVICE_NAME="${SERVICE_NAME:-massive-ingest}"
DOMAIN="${DOMAIN:-forup-mi.cloud.run}"
SA_NAME="${SA_NAME:-forup-massive-ingest}"
SA_EMAIL="${SA_NAME}@${PROJECT_ID}.iam.gserviceaccount.com"
IMAGE="${REGION}-docker.pkg.dev/${PROJECT_ID}/${AR_REPO}/massive-ingest:latest"

# Sizing note:
# - Raw trades_v1 (~3 GB/day) + raw quotes_v1 (~9 GB/day): 32Gi memory, 8 CPU.
JOB_MEMORY="${JOB_MEMORY:-32Gi}"
JOB_CPU="${JOB_CPU:-8}"
JOB_TIMEOUT="${JOB_TIMEOUT:-3600s}"
JOB_PARALLELISM="${JOB_PARALLELISM:-20}"
DUCKDB_MEMORY_LIMIT="${DUCKDB_MEMORY_LIMIT:-20GB}"
UNIVERSES="${UNIVERSES:-SP500}"
SYNC_REFDATA="${SYNC_REFDATA:-true}"
DEPLOY_WEB="${DEPLOY_WEB:-true}"
ENABLE_SCHEDULER="${ENABLE_SCHEDULER:-false}"

echo "==> 1. Ensure GCS bucket exists with Autoclass (ARCHIVE terminal class): gs://${BUCKET_NAME}"
if ! gcloud storage buckets describe "gs://${BUCKET_NAME}" \
  --project="${PROJECT_ID}" --billing-project="${PROJECT_ID}" --quiet >/dev/null 2>&1; then
  gcloud storage buckets create "gs://${BUCKET_NAME}" \
    --project="${PROJECT_ID}" \
    --billing-project="${PROJECT_ID}" \
    --location="${REGION}" \
    --uniform-bucket-level-access \
    --enable-autoclass \
    --autoclass-terminal-storage-class=ARCHIVE \
    --quiet
fi

if [[ "${SYNC_REFDATA}" == "true" ]]; then
  echo "==> 2. Build and upload market-metadata refdata to gs://${BUCKET_NAME}/refdata"
  if [[ ! -x "${METADATA_DIR}/.venv/bin/market-metadata" ]]; then
    uv venv "${METADATA_DIR}/.venv"
    uv pip install --python "${METADATA_DIR}/.venv/bin/python" -e "${METADATA_DIR}[gcs]"
  fi
  "${METADATA_DIR}/.venv/bin/market-metadata" build \
    --storage-uri "gs://${BUCKET_NAME}/refdata"
fi

echo "==> 3. Ensure Artifact Registry repo exists: ${AR_REPO}"
if ! gcloud artifacts repositories describe "${AR_REPO}" \
  --project="${PROJECT_ID}" --billing-project="${PROJECT_ID}" \
  --location="${REGION}" --quiet >/dev/null 2>&1; then
  gcloud artifacts repositories create "${AR_REPO}" \
    --project="${PROJECT_ID}" \
    --billing-project="${PROJECT_ID}" \
    --repository-format=docker \
    --location="${REGION}" \
    --quiet
fi

echo "==> 4. Build and push container image via Cloud Build: ${IMAGE}"
CLOUDSDK_CORE_INTERACTIVE_UX_STYLE=OFF gcloud builds submit \
  --project="${PROJECT_ID}" \
  --billing-project="${PROJECT_ID}" \
  --region="${REGION}" \
  --default-buckets-behavior="regional-user-owned-bucket" \
  --tag="${IMAGE}" \
  "${APP_DIR}" \
  --quiet

echo "==> 5. Ensure dedicated service account exists: ${SA_EMAIL}"
if ! gcloud iam service-accounts describe "${SA_EMAIL}" \
  --project="${PROJECT_ID}" --billing-project="${PROJECT_ID}" --quiet >/dev/null 2>&1; then
  gcloud iam service-accounts create "${SA_NAME}" \
    --project="${PROJECT_ID}" \
    --billing-project="${PROJECT_ID}" \
    --display-name="forup market-data ingestion" \
    --quiet
fi

echo "==> 6. Grant least-privilege IAM (GCS bucket objectAdmin + Secret Manager accessor)"
gcloud storage buckets add-iam-policy-binding "gs://${BUCKET_NAME}" \
  --project="${PROJECT_ID}" \
  --billing-project="${PROJECT_ID}" \
  --member="serviceAccount:${SA_EMAIL}" \
  --role="roles/storage.objectAdmin" \
  --quiet

for SECRET_NAME in massive-api-key massive-s3-access-key-id massive-s3-secret-access-key; do
  gcloud secrets add-iam-policy-binding "${SECRET_NAME}" \
    --project="${PROJECT_ID}" \
    --billing-project="${PROJECT_ID}" \
    --member="serviceAccount:${SA_EMAIL}" \
    --role="roles/secretmanager.secretAccessor" \
    --quiet
done

echo "==> 7. Deploy Cloud Run Job: ${JOB_NAME}"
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
  --set-env-vars="FORUP_STORAGE_URI=gs://${BUCKET_NAME}/massive,FORUP_REFDATA_URI=gs://${BUCKET_NAME}/refdata,FORUP_UNIVERSES=${UNIVERSES},FORUP_KEEP_BRONZE=false,FORUP_DUCKDB_MEMORY_LIMIT=${DUCKDB_MEMORY_LIMIT},FORUP_DUCKDB_THREADS=${JOB_CPU}" \
  --set-secrets="MASSIVE_API_KEY=massive-api-key:latest,MASSIVE_S3_ACCESS_KEY_ID=massive-s3-access-key-id:latest,MASSIVE_S3_SECRET_ACCESS_KEY=massive-s3-secret-access-key:latest" \
  --quiet

if [[ "${DEPLOY_WEB}" == "true" ]]; then
  echo "==> 8. Grant job-scoped roles/run.developer on ${JOB_NAME} to ${SA_EMAIL}"
  gcloud run jobs add-iam-policy-binding "${JOB_NAME}" \
    --project="${PROJECT_ID}" \
    --billing-project="${PROJECT_ID}" \
    --region="${REGION}" \
    --member="serviceAccount:${SA_EMAIL}" \
    --role="roles/run.developer" \
    --quiet

  echo "==> 9. Deploy Web UX Cloud Run Service: ${SERVICE_NAME} (${DOMAIN})"
  CLOUDSDK_CORE_INTERACTIVE_UX_STYLE=OFF gcloud alpha run deploy "${SERVICE_NAME}" \
    --project="${PROJECT_ID}" \
    --billing-project="${PROJECT_ID}" \
    --region="${REGION}" \
    --image="${IMAGE}" \
    --command=massive-ingest \
    --args="serve,--host,0.0.0.0,--port,8080" \
    --service-account="${SA_EMAIL}" \
    --cpu=1 \
    --memory=1Gi \
    --allow-unauthenticated \
    --labels=managed-by=antigravity \
    --domain="${DOMAIN}" \
    --set-env-vars="FORUP_STORAGE_URI=gs://${BUCKET_NAME}/massive,FORUP_REFDATA_URI=gs://${BUCKET_NAME}/refdata,FORUP_RUN_BACKEND=cloud_run,FORUP_GCP_PROJECT=${PROJECT_ID},FORUP_GCP_REGION=${REGION},FORUP_CLOUD_RUN_JOB=${JOB_NAME},FORUP_KEEP_BRONZE=false" \
    --set-secrets="MASSIVE_API_KEY=massive-api-key:latest,MASSIVE_S3_ACCESS_KEY_ID=massive-s3-access-key-id:latest,MASSIVE_S3_SECRET_ACCESS_KEY=massive-s3-secret-access-key:latest" \
    --quiet
fi

if [[ "${ENABLE_SCHEDULER}" == "true" ]]; then
  echo "==> 10. Enabling daily Cloud Scheduler trigger"
  PROJECT_ID="${PROJECT_ID}" REGION="${REGION}" JOB_NAME="${JOB_NAME}" SA_NAME="${SA_NAME}" \
    "${SCRIPT_DIR}/enable_daily_schedule.sh"
else
  echo "==> 10. Skipping Cloud Scheduler setup (ENABLE_SCHEDULER=false)."
  echo "    To enable daily cron later, run:"
  echo "      PROJECT_ID=${PROJECT_ID} ${SCRIPT_DIR}/enable_daily_schedule.sh"
fi
