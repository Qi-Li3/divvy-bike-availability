#!/bin/bash
set -euo pipefail
PROJECT_ID="$(gcloud config get-value project 2>/dev/null)"
BUCKET="${BUCKET:-qili2-scalable-data-2026-divvy-qi-20261205}"
mkdir -p local_data/silver/station_status local_data/silver/trips local_data/silver/trip_quality local_data

gcloud storage rsync --recursive "gs://${BUCKET}/silver/station_status" local_data/silver/station_status
gcloud storage rsync --recursive "gs://${BUCKET}/silver/trips" local_data/silver/trips
gcloud storage rsync --recursive "gs://${BUCKET}/silver/trip_quality" local_data/silver/trip_quality
gcloud storage cp "gs://${BUCKET}/bronze/trips/ingest_summary.json" local_data/ingest_summary.json

# Station ID mapping between historical trips and GBFS.
gcloud storage cp "gs://${BUCKET}/bronze/gbfs/station_information/latest.json" local_data/station_information.json
