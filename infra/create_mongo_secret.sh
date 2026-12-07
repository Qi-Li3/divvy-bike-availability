#!/bin/bash
set -euo pipefail
PROJECT_ID="$(gcloud config get-value project 2>/dev/null)"
SECRET_NAME="${SECRET_NAME:-divvy-mongodb-uri}"
read -r -s -p "Paste MongoDB Atlas URI (input hidden): " MONGODB_URI
echo
if [[ -z "$MONGODB_URI" ]]; then echo "No URI entered."; exit 1; fi
if gcloud secrets describe "$SECRET_NAME" --project "$PROJECT_ID" >/dev/null 2>&1; then
  printf '%s' "$MONGODB_URI" | gcloud secrets versions add "$SECRET_NAME" --data-file=- --project "$PROJECT_ID"
else
  printf '%s' "$MONGODB_URI" | gcloud secrets create "$SECRET_NAME" --replication-policy=automatic --data-file=- --project "$PROJECT_ID"
fi
unset MONGODB_URI
echo "Secret stored. It was not written to this repository."
