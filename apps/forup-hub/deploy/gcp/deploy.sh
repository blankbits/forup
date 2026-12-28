#!/usr/bin/env bash
# Deploy `forup-hub` Cloud Run Service (`forup-hub.cloud.run`).
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
APP_DIR="$(cd "${SCRIPT_DIR}/../.." && pwd)"
REPO_ROOT="$(cd "${APP_DIR}/../.." && pwd)"

PROJECT_ID="${PROJECT_ID:-blankbits}"
REGION="${REGION:-us-east1}"
AR_REPO="${AR_REPO:-forup}"
SERVICE_NAME="${SERVICE_NAME:-forup-hub}"
DOMAIN="${DOMAIN:-forup-hub.cloud.run}"
IMAGE_TAG="${IMAGE_TAG:-$(git -C "${REPO_ROOT}" rev-parse --short HEAD)}"
IMAGE="${REGION}-docker.pkg.dev/${PROJECT_ID}/${AR_REPO}/forup-hub:${IMAGE_TAG}"

CLOUDSDK_CORE_INTERACTIVE_UX_STYLE=OFF gcloud builds submit "${REPO_ROOT}" \
  --config="${APP_DIR}/cloudbuild.deploy.yaml" \
  --substitutions="_IMAGE=${IMAGE}" \
  --project="${PROJECT_ID}" \
  --billing-project="${PROJECT_ID}" \
  --region="${REGION}" \
  --default-buckets-behavior="regional-user-owned-bucket" \
  --quiet

CLOUDSDK_CORE_INTERACTIVE_UX_STYLE=OFF gcloud alpha run deploy "${SERVICE_NAME}" \
  --project="${PROJECT_ID}" \
  --billing-project="${PROJECT_ID}" \
  --region="${REGION}" \
  --image="${IMAGE}" \
  --cpu=1 \
  --memory=512Mi \
  --min-instances=0 \
  --allow-unauthenticated \
  --labels=managed-by=antigravity \
  --domain="${DOMAIN}" \
  --quiet
