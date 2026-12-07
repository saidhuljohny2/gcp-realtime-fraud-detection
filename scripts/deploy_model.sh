#!/usr/bin/env bash
set -euo pipefail
: "${PROJECT_ID:?}" "${ENDPOINT_ID:?create endpoint and export its ID}"
gcloud ai endpoints deploy-model "$ENDPOINT_ID" --project="$PROJECT_ID" --region=us-central1 --model="${MODEL_ID:-fraud_logistic_model}" --display-name=fraud-logistic --machine-type=n1-standard-2 --min-replica-count=1 --max-replica-count=1 --traffic-split=0=100
