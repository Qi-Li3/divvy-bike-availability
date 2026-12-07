#!/bin/bash
set -euo pipefail
PROJECT_ID="$(gcloud config get-value project 2>/dev/null)"
REGION="${REGION:-us-central1}"
BUCKET="${BUCKET:-qili2-scalable-data-2026-divvy-qi-20261205}"
CLUSTER="${CLUSTER:-divvy-spark}"
gcloud dataproc jobs submit pyspark spark/transform_trip_history.py \
  --cluster "$CLUSTER" --region "$REGION" --project "$PROJECT_ID" -- \
  --input "gs://${BUCKET}/bronze/trips/month=*/trips.csv" \
  --output "gs://${BUCKET}/silver/trips" \
  --quality-output "gs://${BUCKET}/silver/trip_quality"
