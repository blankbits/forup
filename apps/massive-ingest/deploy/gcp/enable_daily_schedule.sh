#!/usr/bin/env bash
# Enable the daily Cloud Scheduler cron trigger for `forup-massive-ingest`.
#
# Massive publishes daily Flat Files by ~11:00 AM ET on T+1.
# This schedule runs Tue-Sat at 12:30 PM America/New_York (catching Mon-Fri sessions + restatements).
#
# Note: Enables `cloudscheduler.googleapis.com` and grants `roles/run.invoker` to the
# ingestion service account on the single `forup-massive-ingest` Cloud Run Job.

set -euo pipefail

PROJECT_ID="${PROJECT_ID:?Set PROJECT_ID (e.g. export PROJECT_ID=blankbits)}"
REGION="${REGION:-us-east1}"
JOB_NAME="${JOB_NAME:-forup-massive-ingest}"
SCHEDULER_NAME="${SCHEDULER_NAME:-forup-massive-ingest-trigger}"
SA_NAME="${SA_NAME:-forup-massive-ingest}"
SA_EMAIL="${SA_NAME}@${PROJECT_ID}.iam.gserviceaccount.com"
SCHEDULE="${SCHEDULE:-30 12 * * 2-6}"
TIME_ZONE="${TIME_ZONE:-America/New_York}"

echo "==> 1. Enable Cloud Scheduler API"
gcloud services enable cloudscheduler.googleapis.com \
  --project="${PROJECT_ID}" \
  --quiet

echo "==> 2. Grant roles/run.invoker on ${JOB_NAME} to ${SA_EMAIL}"
gcloud run jobs add-iam-policy-binding "${JOB_NAME}" \
  --project="${PROJECT_ID}" \
  --billing-project="${PROJECT_ID}" \
  --region="${REGION}" \
  --member="serviceAccount:${SA_EMAIL}" \
  --role="roles/run.invoker" \
  --quiet

echo "==> 3. Create or update Cloud Scheduler trigger: ${SCHEDULER_NAME}"
JOB_URI="https://${REGION}-run.googleapis.com/apis/run.googleapis.com/v1/namespaces/${PROJECT_ID}/jobs/${JOB_NAME}:run"

if gcloud scheduler jobs describe "${SCHEDULER_NAME}" \
  --project="${PROJECT_ID}" --billing-project="${PROJECT_ID}" \
  --location="${REGION}" --quiet >/dev/null 2>&1; then
  gcloud scheduler jobs update http "${SCHEDULER_NAME}" \
    --project="${PROJECT_ID}" \
    --billing-project="${PROJECT_ID}" \
    --location="${REGION}" \
    --schedule="${SCHEDULE}" \
    --time-zone="${TIME_ZONE}" \
    --uri="${JOB_URI}" \
    --http-method=POST \
    --oauth-service-account-email="${SA_EMAIL}" \
    --quiet
else
  gcloud scheduler jobs create http "${SCHEDULER_NAME}" \
    --project="${PROJECT_ID}" \
    --billing-project="${PROJECT_ID}" \
    --location="${REGION}" \
    --schedule="${SCHEDULE}" \
    --time-zone="${TIME_ZONE}" \
    --uri="${JOB_URI}" \
    --http-method=POST \
    --oauth-service-account-email="${SA_EMAIL}" \
    --quiet
fi

echo "==> Daily schedule enabled: ${SCHEDULE} (${TIME_ZONE})"
