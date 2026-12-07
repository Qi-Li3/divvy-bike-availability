#!/bin/bash
set -euo pipefail
PROJECT_ID="$(gcloud config get-value project 2>/dev/null)"
REGION="${REGION:-us-central1}"
BUCKET="${BUCKET:-qili2-scalable-data-2026-divvy-qi-20261205}"
CLUSTER="${CLUSTER:-divvy-spark}"
SA_NAME="divvy-spark"
SA_EMAIL="${SA_NAME}@${PROJECT_ID}.iam.gserviceaccount.com"

gcloud services enable dataproc.googleapis.com secretmanager.googleapis.com --project "$PROJECT_ID"
gcloud iam service-accounts create "$SA_NAME" --display-name="Divvy Spark worker" --project "$PROJECT_ID" 2>/dev/null || true
for ROLE in roles/dataproc.worker roles/storage.objectAdmin roles/secretmanager.secretAccessor; do
  gcloud projects add-iam-policy-binding "$PROJECT_ID" --member="serviceAccount:${SA_EMAIL}" --role="$ROLE" >/dev/null
done
PROJECT_NUMBER="$(gcloud projects describe "$PROJECT_ID" --format='value(projectNumber)')"
DATAPROC_AGENT="service-${PROJECT_NUMBER}@dataproc-accounts.iam.gserviceaccount.com"
gcloud iam service-accounts add-iam-policy-binding "$SA_EMAIL" \
  --project "$PROJECT_ID" --member="serviceAccount:${DATAPROC_AGENT}" \
  --role="roles/iam.serviceAccountUser" >/dev/null
gcloud storage cp infra/dataproc_init.sh "gs://${BUCKET}/bootstrap/dataproc_init.sh"

if gcloud dataproc clusters describe "$CLUSTER" --region "$REGION" --project "$PROJECT_ID" >/dev/null 2>&1; then
  echo "Cluster ${CLUSTER} already exists. Reuse it or delete it before recreating."
  exit 0
fi
# Two workers allow Spark to distribute the monthly trip-history transform.
gcloud dataproc clusters create "$CLUSTER" \
  --region "$REGION" --project "$PROJECT_ID" \
  --no-address \
  --network default \
  --image-version 2.2-debian12 \
  --num-workers 2 \
  --master-machine-type e2-standard-2 \
  --worker-machine-type e2-standard-2 \
  --master-boot-disk-size 50GB \
  --worker-boot-disk-size 50GB \
  --service-account "$SA_EMAIL" \
  --scopes cloud-platform \
  --initialization-actions "gs://${BUCKET}/bootstrap/dataproc_init.sh"

echo "Spark cluster ready: ${CLUSTER}. Delete it after the demo to stop compute charges."
