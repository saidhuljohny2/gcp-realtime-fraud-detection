# Real-Time Credit Card Fraud Detection on Google Cloud
## Step-by-Step Teaching & Google Cloud Console Showcase Guide

This guide is designed for **instructors and students** to build, deploy, and demonstrate an end-to-end real-time ML fraud detection system on Google Cloud—explaining **what each service does**, **where to click in the Google Cloud Console**, and **what to show on screen** at every stage.

---

## 1. The Big Picture (Explain This First to Students)

A bank receives thousands of credit card swipes per minute. We want to flag suspicious transactions **in real time** as they arrive.

This project has **two halves**:
1. **Offline Training Path (Batch)**: Generate historical transactions in BigQuery → Engineer features in SQL → Train a Logistic Regression model in BigQuery ML → Deploy it to a Vertex AI Endpoint.
2. **Online Inference Path (Streaming)**: A Python simulator publishes live card transactions to Pub/Sub → Dataflow (Apache Beam) reads each event, looks up the customer's history in BigQuery, computes the exact same 14 features, calls the Vertex AI Endpoint for a fraud probability → Writes all predictions to BigQuery, sends flagged fraud to an Alerts topic, and sends bad/failed messages to an Errors topic → Looker Studio visualizes the results.

```mermaid
flowchart LR
    subgraph Offline["Offline Training (BigQuery + Vertex AI)"]
        A[BigQuery: 100k Synthetic Transactions] --> B[SQL Feature Engineering]
        B --> C[BigQuery ML: Logistic Regression]
        C --> D[Vertex AI Model Registry]
        D --> E[Vertex AI Endpoint]
    end

    subgraph Online["Online Streaming Inference"]
        F[Python Simulator] --> G[Pub/Sub: credit-card-transactions]
        G --> H[Dataflow: Apache Beam]
        A -. Historical Lookup .-> H
        H <--> E
        H --> I[BigQuery: transaction_predictions]
        H --> J[Pub/Sub: fraud-alerts]
        H --> K[Pub/Sub: fraud-processing-errors]
        I --> L[Looker Studio Dashboard]
    end
```

### Key Teaching Points
- **Class `1` = Suspected Fraud**, **Class `0` = Normal (Not Flagged)**.
- **Training/Serving Parity**: The 14 features computed in SQL during training must be computed the **exact same way** in Python during streaming inference.
- **No Data Leakage**: Historical averages and 24-hour transaction counts strictly exclude the current transaction and any future transactions (`transaction_timestamp < current_timestamp`).

---

## 2. Prerequisites & Cloud Shell Setup

Using **Google Cloud Shell** is the easiest way to teach this in a classroom—students don't need to install `gcloud`, `bq`, or Python locally.

### In Google Cloud Console
1. Open [console.cloud.google.com](https://console.cloud.google.com/) and select your billing-enabled project.
2. Click the **Activate Cloud Shell** icon (`>_`) in the top-right toolbar.
3. Upload or clone this repository into Cloud Shell, then `cd` into the project folder:
   ```bash
   cd gcp-realtime-fraud-detection
   ```
4. Set your project ID and install Python dependencies:
   ```bash
   export PROJECT_ID=$(gcloud config get-value project)
   echo "Using Project: $PROJECT_ID"

   python3 -m venv .venv
   source .venv/bin/activate
   pip install -r requirements.txt
   ```

---

## 3. Step 1 — Provision GCP Infrastructure (`scripts/setup.sh`)

### What We Are Creating
- **APIs**: BigQuery, Vertex AI, Pub/Sub, Dataflow, Compute Engine, Cloud Storage, IAM.
- **3 Pub/Sub Topics + 3 Subscriptions**:
  - `credit-card-transactions` / `credit-card-transactions-sub` (incoming raw events)
  - `fraud-alerts` / `fraud-alerts-sub` (flagged fraud events)
  - `fraud-processing-errors` / `fraud-processing-errors-sub` (malformed or failed events)
- **Cloud Storage Bucket**: `gs://<PROJECT_ID>-fraud-dataflow` (for Dataflow staging/temp files and exported model artifacts).
- **Service Account**: `fraud-dataflow-sa@<PROJECT_ID>.iam.gserviceaccount.com` (identity used by Dataflow workers).

### Run in Cloud Shell
```bash
bash scripts/setup.sh
```

Grant your user account permission to launch Dataflow jobs using the worker service account:
```bash
gcloud iam service-accounts add-iam-policy-binding \
  "fraud-dataflow-sa@${PROJECT_ID}.iam.gserviceaccount.com" \
  --member="user:$(gcloud config get-value account)" \
  --role="roles/iam.serviceAccountUser"
```

### Showcase in Google Cloud Console
- **Pub/Sub → Topics**: Show the 3 topics (`credit-card-transactions`, `fraud-alerts`, `fraud-processing-errors`). Explain how Pub/Sub decouples producers from consumers.
- **Pub/Sub → Subscriptions**: Show the 3 matching `-sub` pull subscriptions.
- **Cloud Storage → Buckets**: Show `<PROJECT_ID>-fraud-dataflow` in `us-central1`.
- **IAM & Admin → Service Accounts**: Show `fraud-dataflow-sa` and explain least-privilege worker identities.

---

## 4. Step 2 — Generate Data, Engineer Features & Train the ML Model (`scripts/train.sh`)

### What Happens Under the Hood
Running `scripts/train.sh` executes three SQL files in BigQuery (`US` location):
1. **`sql/01_train.sql`**:
   - Creates dataset `fraud_detection`.
   - Generates `customers` (5,000 customers across Guntur, Hyderabad, Mumbai).
   - Generates `credit_card_transactions` (100,000 synthetic transactions from Jan–Oct 2026, ~2% fraud, partitioned by date and clustered by `customer_id`).
   - Builds `transaction_features` with 14 ML features (including rolling `customer_avg_amount`, `amount_to_avg_ratio`, `transactions_last_24h`, and `Asia/Kolkata` time features).
   - Splits chronologically into `training_data` (Jan–Jul), `validation_data` (Aug 1–Sep 15), and `testing_data` (Sep 16+).
   - Trains `fraud_logistic_model` (`LOGISTIC_REG` with `AUTO_CLASS_WEIGHTS=TRUE`) and registers it in Vertex AI.
2. **`sql/02_serving.sql`**:
   - Creates `transaction_predictions` (sink table for streaming predictions).
   - Creates views: `unique_predictions` (deduplicated), `fraud_daily_summary` (daily KPIs), and `fraud_alerts_view` (flagged fraud only).
3. **`sql/03_evaluate.sql`**:
   - Prints class balance, validation metrics, confusion matrix, and test metrics at threshold `0.5`.

### Run in Cloud Shell
```bash
bash scripts/train.sh
```
*(Takes ~1.5–2 minutes.)*

### Showcase in Google Cloud Console
1. Navigate to **BigQuery → Studio** (left sidebar).
2. Expand your project → **`fraud_detection`** dataset.
3. Click **`credit_card_transactions`** → **Preview** tab: show students the raw transaction columns (`amount`, `merchant_category`, `is_international`, `is_fraud`).
4. Click **`transaction_features`** → **Schema** tab: point out the engineered features (`transaction_hour`, `is_night_transaction`, `customer_avg_amount`, `amount_to_avg_ratio`, `transactions_last_24h`).
5. Click **`fraud_logistic_model`** (under Models):
   - **Details** tab: show `LOGISTIC_REG`, `AUTO_CLASS_WEIGHTS=TRUE`, and Vertex AI registration.
   - **Evaluation** tab: walk students through **Precision**, **Recall**, **F1 Score**, **ROC AUC**, and the **Confusion Matrix**.
   - *Teaching Tip*: Explain why **Accuracy** (~98%) is misleading when only 2% of transactions are fraud—a dumb model that always predicts `0` gets 98% accuracy but 0% recall!

---

## 5. Step 3 — Deploy the Model to a Vertex AI Endpoint

### Create the Endpoint
```bash
gcloud ai endpoints create \
  --region=us-central1 \
  --display-name=fraud-detection-endpoint

export ENDPOINT_ID=$(gcloud ai endpoints list \
  --region=us-central1 \
  --filter="displayName=fraud-detection-endpoint" \
  --format="value(name)")
echo "ENDPOINT_ID=$ENDPOINT_ID"
```

### Deploy the Model
Try deploying the BigQuery ML–registered model directly first:
```bash
bash scripts/deploy_model.sh
```

> **Troubleshooting Note (Important for Instructors):**
> Sometimes BigQuery ML attaches an Explainable AI (`explanationSpec`) config that causes a TensorFlow GraphDef error (`VarHandleOp debug_name`) during Vertex AI deployment.
> If `deploy_model.sh` fails with an Explanation preprocessing error, export the model to GCS and upload it with the standard TF2 serving container instead:
> ```bash
> bq --project_id="$PROJECT_ID" --location=US query --use_legacy_sql=false \
>   "EXPORT MODEL fraud_detection.fraud_logistic_model OPTIONS(URI='gs://${PROJECT_ID}-fraud-dataflow/models/fraud_logistic_model')"
>
> gcloud ai models upload \
>   --project="$PROJECT_ID" \
>   --region=us-central1 \
>   --display-name=fraud-logistic-serving \
>   --container-image-uri=us-docker.pkg.dev/vertex-ai/prediction/tf2-cpu.2-15:latest \
>   --artifact-uri="gs://${PROJECT_ID}-fraud-dataflow/models/fraud_logistic_model"
>
> export MODEL_ID=$(gcloud ai models list \
>   --project="$PROJECT_ID" \
>   --region=us-central1 \
>   --filter="displayName=fraud-logistic-serving" \
>   --format="value(name)")
>
> bash scripts/deploy_model.sh
> ```

*(Deployment takes ~5–15 minutes while Vertex AI provisions the `n1-standard-2` serving node.)*

### Test the Live Endpoint (Mandatory Gate)
Once deployed, run:
```bash
bash scripts/test_endpoint.sh
```
Show students `test_model.json` and the JSON response:
- **Instance 1** (₹85,000, 2 AM, Online, International, 1500 km from home) → `predicted_is_fraud: ["1"]`, fraud probability `~0.9999`
- **Instance 2** (₹1,500, 11 AM, Grocery POS, same city, 5 km from home) → `predicted_is_fraud: ["0"]`, fraud probability `~0.02`

### Showcase in Google Cloud Console
1. Go to **Vertex AI → Model Registry** (set region to **`us-central1`**): show the registered model and version.
2. Go to **Vertex AI → Online prediction (Endpoints)**:
   - Click **`fraud-detection-endpoint`**.
   - Show the **Deployed models** table: **100% traffic split**, **1 active replica (`n1-standard-2`)**.
   - Click **Deploy and test → Test your model** (optional) to paste `test_model.json` and show a live prediction right inside the Console UI!

---

## 6. Step 4 — Deploy the Real-Time Streaming Pipeline on Dataflow

### What `src/pipeline.py` Does for Every Message
1. **Read** raw JSON from `credit-card-transactions-sub`.
2. **Parse & Validate**: Checks all 11 required fields, timezone-aware timestamp, positive amount, valid flags. Invalid messages are routed to `fraud-processing-errors`.
3. **History Lookup (BigQuery)**: Queries `credit_card_transactions` + `unique_predictions` for earlier transactions (`transaction_timestamp < @ts`) to compute `customer_avg_amount` and `transactions_last_24h`.
4. **Feature Engineering**: Computes the exact 14 features in `Asia/Kolkata` timezone.
5. **Online Inference (Vertex AI)**: Calls the Vertex AI Endpoint, extracts the class-1 probability, applies `--threshold` (`0.5`), and assigns `risk_level` (`LOW`, `MEDIUM`, `HIGH`, `CRITICAL`).
6. **Fan-Out Outputs**:
   - **All predictions** → BigQuery `fraud_detection.transaction_predictions` (streaming inserts).
   - **Flagged fraud (`predicted_is_fraud == 1`)** → Pub/Sub `fraud-alerts`.
   - **Any processing or BigQuery write error** → Pub/Sub `fraud-processing-errors`.

### Run in Cloud Shell
```bash
bash scripts/deploy_pipeline.sh
```
*(Wait ~2–3 minutes until the job status becomes **Running**.)*

### Showcase in Google Cloud Console
1. Go to **Dataflow → Jobs** (region **`us-central1`**).
2. Click the running job **`fraud-streaming-...`**.
3. **Job Graph (DAG)** tab — walk students through each visual box in the pipeline:
   - `Read` → `Process` → branches into:
     - `Store` (BigQuery)
     - `Fraud only` → `Encode alerts` → `Alerts` (Pub/Sub)
     - `Merge errors` → `Encode errors` → `Errors` (Pub/Sub)
4. **Job Metrics** tab: show **System lag**, **Data freshness**, and **Worker CPU**.
5. **Logs** tab: show how to inspect worker logs if anything fails.

---

## 7. Step 5 — Live End-to-End Demo (Simulator + Error Test)

Open a **second Cloud Shell tab** (so you can keep watching Dataflow/BigQuery in the Console) and run the transaction simulator:

```bash
export PROJECT_ID=$(gcloud config get-value project)
source .venv/bin/activate
python src/generator.py --project "$PROJECT_ID" --count 50 --interval 2
```
- This publishes 50 realistic credit card transactions (1 every 2 seconds; ~10% intentionally suspicious).

Also send **one malformed message** to demonstrate dead-letter error handling:
```bash
gcloud pubsub topics publish credit-card-transactions \
  --message='not-json' \
  --attribute=transaction_id=invalid-test-001
```

### Showcase Results in Google Cloud Console

#### A. BigQuery Predictions & Summary
Go to **BigQuery → Studio** and run these queries live in front of students:

```sql
-- 1. Latest real-time predictions
SELECT
  transaction_id,
  customer_id,
  amount,
  transaction_city,
  predicted_is_fraud,
  ROUND(fraud_probability, 4) AS fraud_prob,
  risk_level,
  prediction_timestamp
FROM fraud_detection.unique_predictions
ORDER BY prediction_timestamp DESC
LIMIT 20;
```

```sql
-- 2. Daily KPI summary
SELECT *
FROM fraud_detection.fraud_daily_summary
ORDER BY transaction_date DESC;
```

```sql
-- 3. Risk level breakdown
SELECT risk_level, COUNT(*) AS txn_count, ROUND(SUM(amount), 2) AS total_amount
FROM fraud_detection.unique_predictions
GROUP BY risk_level
ORDER BY txn_count DESC;
```

#### B. Pub/Sub Fraud Alerts & Processing Errors
Go to **Pub/Sub → Subscriptions**:
1. Click **`fraud-alerts-sub`** → **Messages** tab → click **PULL**:
   - Show students the real-time JSON alert for flagged transactions (`predicted_is_fraud: 1`, `risk_level: "CRITICAL"` or `"HIGH"`).
   - Explain how a bank would attach a Cloud Function / Cloud Run service here to send SMS/email alerts or freeze a card.
2. Click **`fraud-processing-errors-sub`** → **Messages** tab → click **PULL**:
   - Show students the `{"stage": "parse", "error": "...", "message": "not-json"}` dead-letter message.
   - Explain why production streaming pipelines must never crash on bad input—they route it to a dead-letter topic.

---

## 8. Step 6 — Build the Looker Studio Dashboard

1. Open [lookerstudio.google.com](https://lookerstudio.google.com/) and click **Create → Report**.
2. Select the **BigQuery** connector → **My Projects** → your **`PROJECT_ID`** → **`fraud_detection`**.
3. Add **`fraud_daily_summary`** as your first data source, then add 4 **Scorecards**:
   - **Total Transactions**: `SUM(total_transactions)`
   - **Fraud Predictions**: `SUM(fraud_predictions)`
   - **Suspected Fraud Amount**: `SUM(suspected_fraud_amount)`
   - **Overall Fraud Rate** (click *Add a field*): `SUM(fraud_predictions) / SUM(total_transactions)` (format as Percent)
4. Click **Add data** → add **`unique_predictions`** from BigQuery, then add:
   - **Donut / Bar Chart**: Dimension = `risk_level`, Metric = `Record Count`.
   - **Time Series Chart**: Dimension = `transaction_timestamp` (Date & Hour), Breakdown Dimension = `predicted_is_fraud`, Metric = `Record Count`.
   - **Table**: Dimensions = `transaction_id`, `customer_id`, `merchant_category`, `transaction_city`, `risk_level`; Metrics = `amount`, `fraud_probability`. Add a filter `predicted_is_fraud = 1` to show only flagged alerts.
5. Click **Add a control → Date range control** at the top of the report.
6. Click **View** to present the live dashboard to your class!

---

## 9. Step 7 — Cleanup (CRITICAL to Avoid Ongoing GCP Billing!)

Both **Dataflow streaming workers** and **Vertex AI endpoints** bill per hour even when no transactions are flowing. Always clean up after class!

### Option A: Using `scripts/cleanup.sh`
1. Stop `generator.py` (`Ctrl+C`).
2. Get your `JOB_ID` and `DEPLOYED_MODEL_ID`:
   ```bash
   gcloud dataflow jobs list --region=us-central1 --status=active
   gcloud ai endpoints describe "$ENDPOINT_ID" --region=us-central1 --format='json(deployedModels)'
   ```
3. Drain the Dataflow job:
   ```bash
   export JOB_ID="<your-dataflow-job-id>"
   export DEPLOYED_MODEL_ID="<your-deployed-model-id>"
   CONFIRM_STOP=YES bash scripts/cleanup.sh
   ```
4. Once Dataflow shows **Drained**, undeploy the model from Vertex AI:
   ```bash
   gcloud ai endpoints undeploy-model "$ENDPOINT_ID" \
     --project="$PROJECT_ID" \
     --region=us-central1 \
     --deployed-model-id="$DEPLOYED_MODEL_ID"
   ```

### Option B: Via Google Cloud Console
1. **Dataflow → Jobs** → click your running job → **Stop** → choose **Drain**.
2. **Vertex AI → Online prediction (Endpoints)** → click **`fraud-detection-endpoint`** → click the three dots (`⋮`) next to the deployed model → **Undeploy model** (and optionally delete the endpoint).

---

## 10. Discussion Questions for Students
1. **Why did we split train/validation/test chronologically instead of randomly?**
   *(To prevent future leakage and simulate how the model performs on unseen future transactions.)*
2. **Why is querying BigQuery per transaction in Dataflow fine for a PoC, but not for 10,000 TPS in production?**
   *(BigQuery is an analytical warehouse, not a low-latency key-value store. Production systems use Redis/Bigtable/Vertex AI Feature Store or Apache Beam stateful processing.)*
3. **Why do we use `unique_predictions` (a deduplication view) in BigQuery?**
   *(Pub/Sub has at-least-once delivery, so the same `transaction_id` could be processed twice; `QUALIFY ROW_NUMBER() ... = 1` keeps the latest prediction per transaction for analytics.)*
4. **How would you tune the `0.5` threshold for a real bank?**
   *(Lower threshold = higher recall / catch more fraud, but more false alarms annoying customers. Higher threshold = higher precision, but more missed fraud. Always tune on `validation_data`, never `testing_data`.)*
