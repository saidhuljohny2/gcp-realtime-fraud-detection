#!/usr/bin/env bash
set -euo pipefail
: "${PROJECT_ID:?}" "${ENDPOINT_ID:?}"
cd "$(dirname "$0")/.."
curl --fail-with-body -sS -H "Authorization: Bearer $(gcloud auth print-access-token)" -H 'Content-Type: application/json' "https://us-central1-aiplatform.googleapis.com/v1/projects/${PROJECT_ID}/locations/us-central1/endpoints/${ENDPOINT_ID}:predict" --data-binary @test_model.json
