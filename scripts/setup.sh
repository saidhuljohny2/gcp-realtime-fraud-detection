#!/usr/bin/env bash
set -euo pipefail
: "${PROJECT_ID:?export PROJECT_ID}"
gcloud config set project "$PROJECT_ID"
gcloud services enable bigquery.googleapis.com aiplatform.googleapis.com pubsub.googleapis.com dataflow.googleapis.com compute.googleapis.com storage.googleapis.com iam.googleapis.com
for t in credit-card-transactions fraud-alerts fraud-processing-errors; do
 gcloud pubsub topics describe "$t" >/dev/null 2>&1 || gcloud pubsub topics create "$t"
 gcloud pubsub subscriptions describe "$t-sub" >/dev/null 2>&1 || gcloud pubsub subscriptions create "$t-sub" --topic="$t" --ack-deadline=60
done
bucket="gs://${PROJECT_ID}-fraud-dataflow"
gcloud storage buckets describe "$bucket" >/dev/null 2>&1 || gcloud storage buckets create "$bucket" --location=us-central1
sa="fraud-dataflow-sa@${PROJECT_ID}.iam.gserviceaccount.com"
gcloud iam service-accounts describe "$sa" >/dev/null 2>&1 || gcloud iam service-accounts create fraud-dataflow-sa
for role in dataflow.worker bigquery.jobUser bigquery.dataViewer bigquery.dataEditor pubsub.subscriber pubsub.publisher aiplatform.user; do
 gcloud projects add-iam-policy-binding "$PROJECT_ID" --member="serviceAccount:$sa" --role="roles/$role" --quiet
done
gcloud storage buckets add-iam-policy-binding "$bucket" --member="serviceAccount:$sa" --role=roles/storage.objectAdmin
