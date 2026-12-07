#!/usr/bin/env bash
set -euo pipefail
: "${PROJECT_ID:?}" "${ENDPOINT_ID:?}"
cd "$(dirname "$0")/.."
python src/pipeline.py --app_project="$PROJECT_ID" --endpoint_id="$ENDPOINT_ID" --threshold="${THRESHOLD:-0.5}" --runner=DataflowRunner --project="$PROJECT_ID" --region=us-central1 --job_name="fraud-streaming-$(date +%s)" --temp_location="gs://${PROJECT_ID}-fraud-dataflow/temp" --staging_location="gs://${PROJECT_ID}-fraud-dataflow/staging" --service_account_email="fraud-dataflow-sa@${PROJECT_ID}.iam.gserviceaccount.com" --requirements_file=requirements.txt --save_main_session --streaming --num_workers=1 --max_num_workers=2 --worker_machine_type=n1-standard-2
