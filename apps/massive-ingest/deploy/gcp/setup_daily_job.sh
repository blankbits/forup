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
REPO_ROOT="$(cd "${APP_DIR}/../.." && pwd)"

PROJECT_ID="${PROJECT_ID:-blankbits}"
REGION="${REGION:-us-east1}"
BUCKET_NAME="${BUCKET_NAME:-${PROJECT_ID}-forup-market-data}"
AR_REPO="${AR_REPO:-forup}"
JOB_NAME="${JOB_NAME:-forup-massive-ingest}"
QUEUE_JOB_NAME="${QUEUE_JOB_NAME:-forup-massive-ingest-queue}"
SERVICE_NAME="${SERVICE_NAME:-massive-ingest}"
DOMAIN="${DOMAIN:-forup-mi.cloud.run}"
SA_NAME="${SA_NAME:-forup-massive-ingest}"
SA_EMAIL="${SA_NAME}@${PROJECT_ID}.iam.gserviceaccount.com"
IMAGE_TAG="${IMAGE_TAG:-$(git -C "${REPO_ROOT}" rev-parse --short HEAD)}"
IMAGE="${REGION}-docker.pkg.dev/${PROJECT_ID}/${AR_REPO}/massive-ingest:${IMAGE_TAG}"

# Sizing note:
# - Raw trades_v1 (~3 GB/day) + raw quotes_v1 (~9 GB/day): 32Gi memory, 8 CPU.
JOB_MEMORY="${JOB_MEMORY:-32Gi}"
JOB_CPU="${JOB_CPU:-8}"
JOB_TIMEOUT="${JOB_TIMEOUT:-3600s}"
JOB_PARALLELISM="${JOB_PARALLELISM:-20}"
DUCKDB_MEMORY_LIMIT="${DUCKDB_MEMORY_LIMIT:-20GB}"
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

echo "==> 2. Ensure Artifact Registry repo exists: ${AR_REPO}"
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

echo "==> 3. Build and push container image via Cloud Build: ${IMAGE}"
CLOUDSDK_CORE_INTERACTIVE_UX_STYLE=OFF gcloud builds submit "${REPO_ROOT}" \
  --config="${APP_DIR}/cloudbuild.deploy.yaml" \
  --substitutions="_IMAGE=${IMAGE}" \
  --project="${PROJECT_ID}" \
  --billing-project="${PROJECT_ID}" \
  --region="${REGION}" \
  --default-buckets-behavior="regional-user-owned-bucket" \
  --quiet

echo "==> 4. Ensure dedicated service account exists: ${SA_EMAIL}"
if ! gcloud iam service-accounts describe "${SA_EMAIL}" \
  --project="${PROJECT_ID}" --billing-project="${PROJECT_ID}" --quiet >/dev/null 2>&1; then
  gcloud iam service-accounts create "${SA_NAME}" \
    --project="${PROJECT_ID}" \
    --billing-project="${PROJECT_ID}" \
    --display-name="forup market-data ingestion" \
    --quiet
fi

echo "==> 5. Grant least-privilege IAM (GCS bucket objectAdmin + Secret Manager accessor)"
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

echo "==> 6. Deploy Cloud Run Job: ${JOB_NAME}"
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
  --set-env-vars="FORUP_STORAGE_URI=gs://${BUCKET_NAME},FORUP_KEEP_BRONZE=false,FORUP_DUCKDB_MEMORY_LIMIT=${DUCKDB_MEMORY_LIMIT},FORUP_DUCKDB_THREADS=${JOB_CPU}" \
  --set-secrets="MASSIVE_API_KEY=massive-api-key:latest,MASSIVE_S3_ACCESS_KEY_ID=massive-s3-access-key-id:latest,MASSIVE_S3_SECRET_ACCESS_KEY=massive-s3-secret-access-key:latest" \
  --quiet

echo "==> 6b. Deploy Cloud Run Job: ${QUEUE_JOB_NAME}"
CLOUDSDK_CORE_INTERACTIVE_UX_STYLE=OFF gcloud run jobs deploy "${QUEUE_JOB_NAME}" \
  --project="${PROJECT_ID}" \
  --billing-project="${PROJECT_ID}" \
  --region="${REGION}" \
  --image="${IMAGE}" \
  --service-account="${SA_EMAIL}" \
  --cpu=1 \
  --memory=1Gi \
  --task-timeout=86400s \
  --max-retries=0 \
  --args="--config,/workspace/apps/massive-ingest/config/pipeline.yaml,runs,batch,--start,2021-01-01,--end,2024-12-31,--tasks,20,--poll-seconds,25" \
  --set-env-vars="FORUP_STORAGE_URI=gs://${BUCKET_NAME},FORUP_RUN_BACKEND=cloud_run,FORUP_GCP_PROJECT=${PROJECT_ID},FORUP_GCP_REGION=${REGION},FORUP_CLOUD_RUN_JOB=${JOB_NAME},FORUP_KEEP_BRONZE=false" \
  --set-secrets="MASSIVE_API_KEY=massive-api-key:latest,MASSIVE_S3_ACCESS_KEY_ID=massive-s3-access-key-id:latest,MASSIVE_S3_SECRET_ACCESS_KEY=massive-s3-secret-access-key:latest" \
  --quiet

echo "==> 7. Grant job-scoped roles/run.developer on ${JOB_NAME} to ${SA_EMAIL}"
gcloud run jobs add-iam-policy-binding "${JOB_NAME}" \
  --project="${PROJECT_ID}" \
  --billing-project="${PROJECT_ID}" \
  --region="${REGION}" \
  --member="serviceAccount:${SA_EMAIL}" \
  --role="roles/run.developer" \
  --quiet

if [[ "${DEPLOY_WEB}" == "true" ]]; then
  echo "==> 8. Deploy Web UX Cloud Run Service: ${SERVICE_NAME} (${DOMAIN})"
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
    --min-instances=0 \
    --allow-unauthenticated \
    --labels=managed-by=antigravity \
    --domain="${DOMAIN}" \
    --set-env-vars="FORUP_STORAGE_URI=gs://${BUCKET_NAME},FORUP_RUN_BACKEND=cloud_run,FORUP_GCP_PROJECT=${PROJECT_ID},FORUP_GCP_REGION=${REGION},FORUP_CLOUD_RUN_JOB=${JOB_NAME},FORUP_KEEP_BRONZE=false" \
    --set-secrets="MASSIVE_API_KEY=massive-api-key:latest,MASSIVE_S3_ACCESS_KEY_ID=massive-s3-access-key-id:latest,MASSIVE_S3_SECRET_ACCESS_KEY=massive-s3-secret-access-key:latest" \
    --quiet
fi

if [[ "${ENABLE_SCHEDULER}" == "true" ]]; then
  echo "==> 9. Enabling daily Cloud Scheduler trigger"
  PROJECT_ID="${PROJECT_ID}" REGION="${REGION}" JOB_NAME="${JOB_NAME}" SA_NAME="${SA_NAME}" \
    "${SCRIPT_DIR}/enable_daily_schedule.sh"
else
  echo "==> 9. Skipping Cloud Scheduler setup (ENABLE_SCHEDULER=false)."
  echo "    To enable daily cron later, run:"
  echo "      PROJECT_ID=${PROJECT_ID} ${SCRIPT_DIR}/enable_daily_schedule.sh"
fi
