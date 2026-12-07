#!/bin/bash
set -euo pipefail
PROJECT_ID="$(gcloud config get-value project 2>/dev/null)"
if [[ -z "$PROJECT_ID" || "$PROJECT_ID" == "(unset)" ]]; then echo "Set an active GCP project first."; exit 1; fi
REGION="${REGION:-us-central1}"
BUCKET="${BUCKET:-qili2-scalable-data-2026-divvy-qi-20261205}"
COLLECTOR_SA="divvy-collector@${PROJECT_ID}.iam.gserviceaccount.com"
SCHEDULER_SA="divvy-scheduler@${PROJECT_ID}.iam.gserviceaccount.com"

# Does not create or upgrade a billing account. Stop if the project is not already enabled for these services.
gcloud services enable run.googleapis.com cloudscheduler.googleapis.com storage.googleapis.com cloudbuild.googleapis.com artifactregistry.googleapis.com --project "$PROJECT_ID"
if ! gcloud storage buckets describe "gs://${BUCKET}" >/dev/null 2>&1; then
  gcloud storage buckets create "gs://${BUCKET}" --location "$REGION" --uniform-bucket-level-access
fi

gcloud iam service-accounts create divvy-collector --display-name="Divvy GBFS collector" --project "$PROJECT_ID" 2>/dev/null || true
gcloud iam service-accounts create divvy-scheduler --display-name="Divvy Cloud Scheduler invoker" --project "$PROJECT_ID" 2>/dev/null || true
gcloud storage buckets add-iam-policy-binding "gs://${BUCKET}" --member="serviceAccount:${COLLECTOR_SA}" --role="roles/storage.objectAdmin" >/dev/null

# Allow the Cloud Scheduler service agent to mint the OIDC token for its invoker SA.
PROJECT_NUMBER="$(gcloud projects describe "$PROJECT_ID" --format='value(projectNumber)')"
SCHEDULER_AGENT="service-${PROJECT_NUMBER}@gcp-sa-cloudscheduler.iam.gserviceaccount.com"
gcloud projects add-iam-policy-binding "$PROJECT_ID" --member="serviceAccount:${SCHEDULER_AGENT}" --role="roles/cloudscheduler.serviceAgent" >/dev/null
gcloud iam service-accounts add-iam-policy-binding "$SCHEDULER_SA" \
  --project "$PROJECT_ID" --member="serviceAccount:${SCHEDULER_AGENT}" \
  --role="roles/iam.serviceAccountTokenCreator" >/dev/null

gcloud run deploy divvy-collector \
  --source collector \
  --region "$REGION" \
  --project "$PROJECT_ID" \
  --service-account "$COLLECTOR_SA" \
  --set-env-vars "GCS_BUCKET=${BUCKET}" \
  --no-allow-unauthenticated \
  --memory 512Mi --cpu 1 --timeout 60s --max-instances 1
SERVICE_URL="$(gcloud run services describe divvy-collector --region "$REGION" --project "$PROJECT_ID" --format='value(status.url)')"
gcloud run services add-iam-policy-binding divvy-collector \
  --region "$REGION" --project "$PROJECT_ID" \
  --member="serviceAccount:${SCHEDULER_SA}" --role="roles/run.invoker" >/dev/null

if gcloud scheduler jobs describe divvy-poll --location "$REGION" --project "$PROJECT_ID" >/dev/null 2>&1; then
  gcloud scheduler jobs update http divvy-poll --location "$REGION" --project "$PROJECT_ID" \
    --schedule="* * * * *" --uri="${SERVICE_URL}/collect" --http-method=POST \
    --oidc-service-account-email="${SCHEDULER_SA}" --oidc-token-audience="${SERVICE_URL}" --attempt-deadline=60s
else
  gcloud scheduler jobs create http divvy-poll --location "$REGION" --project "$PROJECT_ID" \
    --schedule="* * * * *" --uri="${SERVICE_URL}/collect" --http-method=POST \
    --oidc-service-account-email="${SCHEDULER_SA}" --oidc-token-audience="${SERVICE_URL}" --attempt-deadline=60s
fi

echo "Collector deployed. Bucket: gs://${BUCKET}"
echo "Cloud Scheduler invokes ${SERVICE_URL}/collect every minute."
echo "Run once now: gcloud scheduler jobs run divvy-poll --location ${REGION} --project ${PROJECT_ID}"
