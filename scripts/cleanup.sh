#!/usr/bin/env bash
set -euo pipefail
: "${PROJECT_ID:?}" "${ENDPOINT_ID:?}" "${DEPLOYED_MODEL_ID:?}" "${JOB_ID:?}"
[[ "${CONFIRM_STOP:-}" == YES ]] || { echo 'Set CONFIRM_STOP=YES after stopping generator'; exit 1; }
gcloud dataflow jobs drain "$JOB_ID" --project="$PROJECT_ID" --region=us-central1
echo 'Wait for job to reach Drained before undeploying. Then run:'
echo "gcloud ai endpoints undeploy-model $ENDPOINT_ID --project=$PROJECT_ID --region=us-central1 --deployed-model-id=$DEPLOYED_MODEL_ID"
