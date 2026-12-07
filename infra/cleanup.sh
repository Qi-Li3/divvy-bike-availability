#!/bin/bash
set -euo pipefail
PROJECT_ID="$(gcloud config get-value project 2>/dev/null)"
REGION="${REGION:-us-central1}"
CLUSTER="${CLUSTER:-divvy-spark}"
# Stop compute/scheduler resources. GCS data and the Atlas cluster are intentionally preserved.
gcloud scheduler jobs delete divvy-poll --location "$REGION" --project "$PROJECT_ID" --quiet 2>/dev/null || true
gcloud run services delete divvy-collector --region "$REGION" --project "$PROJECT_ID" --quiet 2>/dev/null || true
gcloud dataproc clusters delete "$CLUSTER" --region "$REGION" --project "$PROJECT_ID" --quiet 2>/dev/null || true
# Remove project-specific network resources after Dataproc.
gcloud compute routers nats delete divvy-nat   --router=divvy-nat-router   --region="$REGION" --project="$PROJECT_ID" --quiet

gcloud compute routers delete divvy-nat-router   --region="$REGION" --project="$PROJECT_ID" --quiet

gcloud compute addresses delete divvy-nat-ip   --region="$REGION" --project="$PROJECT_ID" --quiet

if [[ "${DELETE_DATA:-0}" == "1" ]]; then
  BUCKET="${BUCKET:-qili2-scalable-data-2026-divvy-qi-20261205}"
  echo "Deleting gs://${BUCKET} and all collected data..."
  gcloud storage rm --recursive "gs://${BUCKET}"
fi
echo "Cloud compute resources stopped. Data was preserved unless DELETE_DATA=1."
