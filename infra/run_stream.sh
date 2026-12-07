#!/bin/bash
set -euo pipefail
PROJECT_ID="$(gcloud config get-value project 2>/dev/null)"
REGION="${REGION:-us-central1}"
BUCKET="${BUCKET:-qili2-scalable-data-2026-divvy-qi-20261205}"
CLUSTER="${CLUSTER:-divvy-spark}"
gcloud dataproc jobs submit pyspark spark/stream_station_status.py \
  --cluster "$CLUSTER" --region "$REGION" --project "$PROJECT_ID" --async -- \
  --input "gs://${BUCKET}/bronze/gbfs/station_status" \
  --metadata "gs://${BUCKET}/bronze/gbfs/station_information/latest.json" \
  --output "gs://${BUCKET}/silver/station_status" \
  --checkpoint "gs://${BUCKET}/checkpoints/station_status" \
  --mongo-secret divvy-mongodb-uri --mongo-db divvy
