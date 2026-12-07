#!/usr/bin/env bash
set -euo pipefail
: "${PROJECT_ID:?export PROJECT_ID}"
cd "$(dirname "$0")/.."
for file in sql/01_train.sql sql/02_serving.sql sql/03_evaluate.sql; do
 bq --project_id="$PROJECT_ID" --location=US query --use_legacy_sql=false < "$file"
done
