#!/usr/bin/env bash
# Template script to deploy `massive-ingest sync` as a daily GCP Cloud Run Job triggered by Cloud Scheduler.
#
# Review variables below before running. Prerequisites:
#   1. `gcloud auth` active and target project selected.
#   2. Secret Manager secrets created for Massive credentials:
#        gcloud secrets create massive-api-key --replication-policy=automatic
#        gcloud secrets create massive-s3-access-key-id --replication-policy=automatic
#        gcloud secrets create massive-s3-secret-access-key --replication-policy=automatic
#      (add secret versions with your Massive keys from https://massive.com/dashboard)
#
# Massive publishes daily Flat Files by ~11:00 AM ET on T+1.
# This schedule runs Tue-Sat at 12:30 PM America/New_York (catching Mon-Fri sessions + restatements).

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
APP_DIR="$(cd "${SCRIPT_DIR}/../.." && pwd)"

PROJECT_ID="${PROJECT_ID:?Set PROJECT_ID (e.g. export PROJECT_ID=blankbits)}"
REGION="${REGION:-us-east1}"
BUCKET_NAME="${BUCKET_NAME:-${PROJECT_ID}-forup-market-data}"
AR_REPO="${AR_REPO:-forup}"
JOB_NAME="${JOB_NAME:-forup-massive-ingest}"
SCHEDULER_NAME="${SCHEDULER_NAME:-forup-massive-ingest-trigger}"
SA_NAME="${SA_NAME:-forup-massive-ingest}"
SA_EMAIL="${SA_NAME}@${PROJECT_ID}.iam.gserviceaccount.com"
IMAGE="${REGION}-docker.pkg.dev/${PROJECT_ID}/${AR_REPO}/massive-ingest:latest"

# Sizing note:
# - day_aggs + minute_aggs + trades_v1 (~3 GB .csv.gz/day): 16Gi memory, 4 CPU is comfortable.
# - If enabling quotes_v1 (~9 GB .csv.gz/day), consider 32Gi memory or a Cloud Batch / GCE VM job.
JOB_MEMORY="${JOB_MEMORY:-16Gi}"
JOB_CPU="${JOB_CPU:-4}"
JOB_TIMEOUT="${JOB_TIMEOUT:-3600s}"
DUCKDB_MEMORY_LIMIT="${DUCKDB_MEMORY_LIMIT:-10GB}"

echo "==> 1. Ensure GCS bucket exists: gs://${BUCKET_NAME}"
if ! gcloud storage buckets describe "gs://${BUCKET_NAME}" --project="${PROJECT_ID}" >/dev/null 2>&1; then
  gcloud storage buckets create "gs://${BUCKET_NAME}" \
    --project="${PROJECT_ID}" \
    --location="${REGION}" \
    --uniform-bucket-level-access
fi

echo "==> 2. Optional: transition bronze/ raw .csv.gz objects to Coldline/Archive via lifecycle rule"
cat > /tmp/forup_lifecycle.json <<'EOF'
{
  "rule": [
    {
      "action": {"type": "SetStorageClass", "storageClass": "ARCHIVE"},
      "condition": {"age": 30, "matchesPrefix": ["massive/bronze/"]}
    }
  ]
}
EOF
gcloud storage buckets update "gs://${BUCKET_NAME}" \
  --project="${PROJECT_ID}" \
  --lifecycle-file=/tmp/forup_lifecycle.json
rm -f /tmp/forup_lifecycle.json

echo "==> 3. Ensure Artifact Registry repo exists: ${AR_REPO}"
if ! gcloud artifacts repositories describe "${AR_REPO}" \
  --project="${PROJECT_ID}" --location="${REGION}" >/dev/null 2>&1; then
  gcloud artifacts repositories create "${AR_REPO}" \
    --project="${PROJECT_ID}" \
    --repository-format=docker \
    --location="${REGION}"
fi

echo "==> 4. Build and push container image via Cloud Build: ${IMAGE}"
gcloud builds submit \
  --project="${PROJECT_ID}" \
  --region="${REGION}" \
  --default-buckets-behavior="regional-user-owned-bucket" \
  --tag="${IMAGE}" \
  "${APP_DIR}"

echo "==> 5. Ensure dedicated service account exists: ${SA_EMAIL}"
if ! gcloud iam service-accounts describe "${SA_EMAIL}" --project="${PROJECT_ID}" >/dev/null 2>&1; then
  gcloud iam service-accounts create "${SA_NAME}" \
    --project="${PROJECT_ID}" \
    --display-name="forup daily market-data ingestion"
fi

echo "==> 6. Grant least-privilege IAM (GCS bucket objectAdmin + Secret Manager accessor)"
gcloud storage buckets add-iam-policy-binding "gs://${BUCKET_NAME}" \
  --project="${PROJECT_ID}" \
  --member="serviceAccount:${SA_EMAIL}" \
  --role="roles/storage.objectAdmin"

for SECRET_NAME in massive-api-key massive-s3-access-key-id massive-s3-secret-access-key; do
  gcloud secrets add-iam-policy-binding "${SECRET_NAME}" \
    --project="${PROJECT_ID}" \
    --member="serviceAccount:${SA_EMAIL}" \
    --role="roles/secretmanager.secretAccessor" \
    --quiet
done

echo "==> 7. Deploy Cloud Run Job: ${JOB_NAME}"
gcloud run jobs deploy "${JOB_NAME}" \
  --project="${PROJECT_ID}" \
  --region="${REGION}" \
  --image="${IMAGE}" \
  --service-account="${SA_EMAIL}" \
  --cpu="${JOB_CPU}" \
  --memory="${JOB_MEMORY}" \
  --task-timeout="${JOB_TIMEOUT}" \
  --max-retries=1 \
  --set-env-vars="FORUP_STORAGE_URI=gs://${BUCKET_NAME}/massive,FORUP_DUCKDB_MEMORY_LIMIT=${DUCKDB_MEMORY_LIMIT},FORUP_DUCKDB_THREADS=${JOB_CPU}" \
  --set-secrets="MASSIVE_API_KEY=massive-api-key:latest,MASSIVE_S3_ACCESS_KEY_ID=massive-s3-access-key-id:latest,MASSIVE_S3_SECRET_ACCESS_KEY=massive-s3-secret-access-key:latest" \
  --quiet

echo "==> 8. Schedule daily execution via Cloud Scheduler (Tue-Sat 12:30 PM ET)"
JOB_URI="https://${REGION}-run.googleapis.com/apis/run.googleapis.com/v1/namespaces/${PROJECT_ID}/jobs/${JOB_NAME}:run"

gcloud run jobs add-iam-policy-binding "${JOB_NAME}" \
  --project="${PROJECT_ID}" \
  --region="${REGION}" \
  --member="serviceAccount:${SA_EMAIL}" \
  --role="roles/run.invoker"

if gcloud scheduler jobs describe "${SCHEDULER_NAME}" \
  --project="${PROJECT_ID}" --location="${REGION}" >/dev/null 2>&1; then
  gcloud scheduler jobs update http "${SCHEDULER_NAME}" \
    --project="${PROJECT_ID}" \
    --location="${REGION}" \
    --schedule="30 12 * * 2-6" \
    --time-zone="America/New_York" \
    --uri="${JOB_URI}" \
    --http-method=POST \
    --oauth-service-account-email="${SA_EMAIL}"
else
  gcloud scheduler jobs create http "${SCHEDULER_NAME}" \
    --project="${PROJECT_ID}" \
    --location="${REGION}" \
    --schedule="30 12 * * 2-6" \
    --time-zone="America/New_York" \
    --uri="${JOB_URI}" \
    --http-method=POST \
    --oauth-service-account-email="${SA_EMAIL}"
fi

echo "==> Done! Test manually with:"
echo "    gcloud run jobs execute ${JOB_NAME} --project=${PROJECT_ID} --region=${REGION} --wait"
