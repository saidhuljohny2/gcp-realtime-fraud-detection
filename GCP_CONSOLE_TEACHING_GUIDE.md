# Real-Time Credit Card Fraud Detection on Google Cloud — Step-by-Step Console Teaching Guide

This guide walks through building and demonstrating the **End-to-End Real-Time Credit Card Fraud Detection** project directly in the **Google Cloud Console** (and Cloud Shell for Python commands) **without running any `.sh` automation scripts**. Every step explains *what* you are creating, *why* it exists, *what data it holds*, and *how the SQL tables, views, and services depend on one another*.

---

## 1. Big Picture Architecture

```mermaid
flowchart TD
    subgraph Offline["Offline Training Path (BigQuery + Vertex AI)"]
        C[customers<br/>5,000 synthetic profiles] --> T[credit_card_transactions<br/>100,000 historical txns]
        T --> F[transaction_features<br/>14 engineered ML features]
        C --> F
        F --> TR[training_data<br/>Jan - Jul 2026]
        F --> VA[validation_data<br/>Aug 1 - Sep 15, 2026]
        F --> TE[testing_data<br/>Sep 16 - Oct 31, 2026]
        TR --> M[fraud_logistic_model<br/>BigQuery ML Logistic Regression]
        M -->|Export to GCS & Upload| VR[Vertex AI Model Registry]
        VR --> EP[Vertex AI Endpoint<br/>us-central1]
    end

    subgraph Online["Online Real-Time Inference Path"]
        GEN[Python Simulator<br/>src/generator.py] -->|Raw JSON| PS_IN[Pub/Sub: credit-card-transactions]
        PS_IN --> DF[Dataflow / Apache Beam<br/>src/pipeline.py]
        T -.->|Historical Lookup| DF
        C -.->|Customer Baseline| DF
        DF <-->|Online Prediction| EP
        DF -->|All Predictions| BQ_P[transaction_predictions]
        BQ_P --> V_U[View: unique_predictions]
        V_U -.->|Recent Streaming History| DF
        V_U --> V_D[View: fraud_daily_summary]
        V_U --> V_A[View: fraud_alerts_view]
        DF -->|Flagged Fraud Only| PS_AL[Pub/Sub: fraud-alerts]
        DF -->|Parse / BQ / Model Errors| PS_ER[Pub/Sub: fraud-processing-errors]
        V_D --> LS[Looker Studio Dashboard]
        V_U --> LS
    end
```

### Teaching Moment for Students
- **Two halves of an ML system:**
  1. **Offline (Batch):** Generate/collect historical data, engineer features, train & evaluate a model, and deploy it to an API endpoint.
  2. **Online (Streaming):** As each new transaction arrives, compute the *exact same features* in real time, call the model endpoint, store the result, and trigger alerts.
- **Important concept:** Class `1` means **suspected fraud** (to be reviewed/alerted), not confirmed fraud. Class `0` means **not flagged**.

---

## 2. Phase 1 — GCP Project Setup (Google Cloud Console)

### Step 1.1: Enable Required APIs
1. Open the [Google Cloud Console](https://console.cloud.google.com/) and select your project.
2. Go to **APIs & Services → Library** (or use the top search bar).
3. Search for and **Enable** each of these 7 APIs:
   - **BigQuery API** (data warehouse + BigQuery ML)
   - **Vertex AI API** (model registry + online prediction endpoint)
   - **Cloud Pub/Sub API** (real-time event messaging)
   - **Dataflow API** (managed Apache Beam streaming runner)
   - **Compute Engine API** (worker VMs for Dataflow and Vertex AI)
   - **Cloud Storage API** (staging bucket for Dataflow & exported ML model)
   - **Identity and Access Management (IAM) API** (worker service account)

### Step 1.2: Create Pub/Sub Topics and Subscriptions
1. Go to **Pub/Sub → Topics** and click **Create topic**.
2. Create the following **3 topics** (keep **"Add a default subscription"** checked — or create the subscriptions manually right after):

| Topic Name | Subscription Name | Ack Deadline | Purpose |
|---|---|---|---|
| `credit-card-transactions` | `credit-card-transactions-sub` | `60s` | Incoming raw transaction JSON events from the simulator. |
| `fraud-alerts` | `fraud-alerts-sub` | `60s` | Outgoing enriched JSON events where `predicted_is_fraud = 1`. |
| `fraud-processing-errors` | `fraud-processing-errors-sub` | `60s` | Dead-letter / error events (malformed JSON, unknown customer, BigQuery write failures). |

> **Why Pub/Sub?** It decouples the transaction producer (payment gateway / simulator) from the consumer (Dataflow). If Dataflow is briefly slow or restarting, Pub/Sub buffers messages so nothing is lost.

### Step 1.3: Create a Cloud Storage Bucket
1. Go to **Cloud Storage → Buckets** and click **Create**.
2. **Name:** `<YOUR_PROJECT_ID>-fraud-dataflow` (e.g., `my-project-fraud-dataflow`).
3. **Location type:** Region → **`us-central1`**.
4. Leave defaults for storage class and access control, then click **Create**.

> **Why this bucket?** Dataflow needs a GCS bucket for `temp/` and `staging/` files, and we also use `models/` in this bucket to store the exported BigQuery ML model before uploading to Vertex AI.

### Step 1.4: Create the Dataflow Worker Service Account
1. Go to **IAM & Admin → Service Accounts** and click **Create Service Account**.
2. **Service account name:** `fraud-dataflow-sa` (email becomes `fraud-dataflow-sa@<YOUR_PROJECT_ID>.iam.gserviceaccount.com`).
3. Click **Create and Continue**, then grant these **Project Roles**:
   - `Dataflow Worker` (`roles/dataflow.worker`)
   - `BigQuery Job User` (`roles/bigquery.jobUser`)
   - `BigQuery Data Viewer` (`roles/bigquery.dataViewer`)
   - `BigQuery Data Editor` (`roles/bigquery.dataEditor`)
   - `Pub/Sub Subscriber` (`roles/pubsub.subscriber`)
   - `Pub/Sub Publisher` (`roles/pubsub.publisher`)
   - `Vertex AI User` (`roles/aiplatform.user`)
4. Click **Done**.
5. Go to **Cloud Storage → Buckets → `<YOUR_PROJECT_ID>-fraud-dataflow` → Permissions → Grant Access**:
   - Add `fraud-dataflow-sa@<YOUR_PROJECT_ID>.iam.gserviceaccount.com` with role **`Storage Object Admin`**.

> **Teaching Moment:** Never run Dataflow workers with overly broad `Owner` permissions. Creating a dedicated worker service account (`fraud-dataflow-sa`) follows least-privilege principles.

---

## 3. Phase 2 — BigQuery Data, Feature Engineering & Training

Open **BigQuery → Studio** in the Google Cloud Console.

### Complete Table, View & SQL Dependency Map

```mermaid
flowchart LR
    S0[Dataset: fraud_detection<br/>Location: US] --> T1[1. customers]
    T1 --> TMP1[TEMP: seed]
    TMP1 --> TMP2[TEMP: details]
    T1 --> TMP2
    TMP2 --> T2[2. credit_card_transactions<br/>Partitioned by Date, Clustered by customer_id]
    T2 --> T3[3. transaction_features<br/>Window functions + 14 features]
    T1 --> T3
    T3 --> T4[4a. training_data<br/>Jan - Jul 2026]
    T3 --> T5[4b. validation_data<br/>Aug 1 - Sep 15, 2026]
    T3 --> T6[4c. testing_data<br/>Sep 16+ 2026]
    T4 --> M1[5. MODEL: fraud_logistic_model]
    M1 --> EV[6. ML.EVALUATE &<br/>ML.CONFUSION_MATRIX]
    T5 --> EV
    T6 --> EV

    DF[Dataflow Streaming Pipeline] --> T7[7. transaction_predictions]
    T7 --> V1[8a. VIEW: unique_predictions]
    V1 --> V2[8b. VIEW: fraud_daily_summary]
    V1 --> V3[8c. VIEW: fraud_alerts_view]
```

### Summary of Every BigQuery Object

| # | Object Name | Type | Depends On | What Data It Holds & Why It Exists |
|---|---|---|---|---|
| 1 | `fraud_detection.customers` | Table | None | **5,000 synthetic customers** (`CUST00001`–`CUST05000`), each with a home `customer_city` (`Guntur`, `Hyderabad`, `Mumbai`) and baseline `average_transaction_amount` (₹500–₹10,000). Used as a lookup for home city and fallback average spend for brand-new customers. |
| — | `seed` & `details` | Temp Tables | `customers` | **Intermediate generation tables** (exist only during script execution). Materializes `RAND()` values once so BigQuery doesn't re-evaluate volatile random numbers across columns. |
| 2 | `fraud_detection.credit_card_transactions` | Table | `details` | **100,000 historical transactions** (Jan–Oct 2026, `Asia/Kolkata`) with ~2% labeled `is_fraud = 1`. Partitioned by `DATE(transaction_timestamp)` and clustered by `customer_id` for fast per-customer history lookups. |
| 3 | `fraud_detection.transaction_features` | Table | `credit_card_transactions`, `customers` | **100,000 rows with 14 ML features** computed using strict look-back window functions (`RANGE BETWEEN ... AND 1 PRECEDING`) to prevent data leakage. |
| 4a | `fraud_detection.training_data` | Table | `transaction_features` | **Jan–Jul 2026** subset (~70% of data). Used to fit the Logistic Regression model. |
| 4b | `fraud_detection.validation_data` | Table | `transaction_features` | **Aug 1–Sep 15, 2026** subset (~15%). Used to check precision/recall/confusion matrix and tune thresholds. |
| 4c | `fraud_detection.testing_data` | Table | `transaction_features` | **Sep 16–Oct 31, 2026** subset (~15%). Held-out final evaluation set (never used for tuning). |
| 5 | `fraud_detection.fraud_logistic_model` | BQML Model | `training_data` | **Binary Logistic Regression classifier** trained on the 14 features with `AUTO_CLASS_WEIGHTS=TRUE` to handle the 2% fraud class imbalance. |
| 6 | `fraud_detection.transaction_predictions` | Table | Dataflow (online) | **Append-only sink table** storing every real-time transaction, its 14 computed features, `predicted_is_fraud`, `fraud_probability`, `risk_level`, `prediction_timestamp`, and `model_version`. |
| 7a | `fraud_detection.unique_predictions` | View | `transaction_predictions` | **Deduplicated view** keeping the latest prediction per `transaction_id` (`ROW_NUMBER() ... = 1`). Protects analytics from at-least-once streaming duplicates. |
| 7b | `fraud_detection.fraud_daily_summary` | View | `unique_predictions` | **Daily KPI rollup** (in `Asia/Kolkata`): total transactions, fraud predictions, total amount, suspected fraud amount, and fraud %. Feeds Looker Studio scorecards. |
| 7c | `fraud_detection.fraud_alerts_view` | View | `unique_predictions` | **Filtered view** showing only rows where `predicted_is_fraud = 1`. Feeds alert tables/monitoring. |

---

### Step 2.1: Create Dataset & Synthetic Data (`sql/01_train.sql` — Part 1)
In BigQuery Studio, open a new SQL tab (ensure query settings location is **`US`**) and run:

```sql
-- 1. Create the dataset in the US multi-region
CREATE SCHEMA IF NOT EXISTS fraud_detection OPTIONS(location='US');

-- 2. Create 5,000 synthetic customers
CREATE OR REPLACE TABLE fraud_detection.customers AS
SELECT
  FORMAT('CUST%05d', id) AS customer_id,
  ['Guntur', 'Hyderabad', 'Mumbai'][OFFSET(MOD(id, 3))] AS customer_city,
  CAST(500 + MOD(id * 137, 9500) AS FLOAT64) AS average_transaction_amount
FROM UNNEST(GENERATE_ARRAY(1, 5000)) AS id;
```

Next, generate the **100,000 historical transactions** with realistic synthetic fraud patterns (~2% fraud: higher amounts ₹10k–₹100k, late-night hours 0–5 AM, more `Online` and international/`Dubai` transactions, larger distances):

```sql
CREATE TEMP TABLE seed AS
SELECT
  id,
  FORMAT('CUST%05d', 1 + CAST(FLOOR(RAND() * 5000) AS INT64)) AS customer_id,
  IF(RAND() < 0.02, 1, 0) AS is_fraud,
  RAND() AS r, RAND() AS r2, RAND() AS r3, RAND() AS r4, RAND() AS r5
FROM UNNEST(GENERATE_ARRAY(1, 100000)) AS id;

CREATE TEMP TABLE details AS
SELECT
  s.*,
  c.customer_city,
  ROUND(IF(is_fraud = 1 AND r < 0.75, 10000 + r2 * 90000, 50 + r2 * c.average_transaction_amount * 3), 2) AS amount,
  IF(is_fraud = 1 AND r3 < 0.65, CAST(FLOOR(r4 * 6) AS INT64), MOD(id, 24)) AS hr,
  IF(is_fraud = 1 AND r4 < 0.4 OR is_fraud = 0 AND r4 < 0.03, 1, 0) AS is_international,
  ROUND(IF(is_fraud = 1 AND r5 < 0.7, 100 + r2 * 1900, r2 * 150), 2) AS distance_from_home_km,
  IF(is_fraud = 1 AND r3 < 0.75, 'Online', ['Online', 'POS', 'ATM'][OFFSET(MOD(id, 3))]) AS transaction_type
FROM seed s
JOIN fraud_detection.customers c USING (customer_id);

CREATE OR REPLACE TABLE fraud_detection.credit_card_transactions
PARTITION BY DATE(transaction_timestamp)
CLUSTER BY customer_id AS
SELECT
  FORMAT('TXN%07d', id) AS transaction_id,
  customer_id,
  TIMESTAMP(
    DATETIME(DATE_ADD(DATE '2026-01-01', INTERVAL MOD(id, 304) DAY), TIME(hr, MOD(DIV(id, 24), 60), MOD(id, 60))),
    'Asia/Kolkata'
  ) AS transaction_timestamp,
  amount,
  ['Grocery', 'Electronics', 'Shopping', 'Restaurant', 'Fuel', 'Travel', 'Entertainment'][OFFSET(MOD(id, 7))] AS merchant_category,
  transaction_type,
  customer_city,
  IF(is_international = 1, 'Dubai', IF(distance_from_home_km < 50, customer_city, 'Pune')) AS transaction_city,
  CASE transaction_type
    WHEN 'POS' THEN 'POS Terminal'
    WHEN 'ATM' THEN 'ATM Machine'
    ELSE ['Mobile', 'Desktop', 'Tablet'][OFFSET(MOD(id, 3))]
  END AS device_type,
  is_international,
  distance_from_home_km,
  is_fraud
FROM details;
```

> **Showcase to Students:** Click `credit_card_transactions` in the BigQuery Explorer → **Preview** tab, and point out the **Details** tab showing `Partitioned by: DAY` and `Clustered by: customer_id`.

---

### Step 2.2: Feature Engineering & Chronological Splits (`sql/01_train.sql` — Part 2)
Run this query to compute the **14 ML features** and split the data chronologically:

```sql
CREATE OR REPLACE TABLE fraud_detection.transaction_features AS
WITH h AS (
  SELECT
    t.*,
    -- Average of strictly EARLIER transactions for this customer (no data leakage!)
    AVG(amount) OVER (
      PARTITION BY customer_id
      ORDER BY UNIX_MICROS(transaction_timestamp)
      RANGE BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
    ) AS avg_amt,
    -- Count of strictly EARLIER transactions in the past 24 hours (86,400,000,000 micros)
    COUNT(*) OVER (
      PARTITION BY customer_id
      ORDER BY UNIX_MICROS(transaction_timestamp)
      RANGE BETWEEN 86400000000 PRECEDING AND 1 PRECEDING
    ) AS transactions_last_24h
  FROM fraud_detection.credit_card_transactions t
)
SELECT
  h.* EXCEPT (avg_amt),
  EXTRACT(HOUR FROM transaction_timestamp AT TIME ZONE 'Asia/Kolkata') AS transaction_hour,
  FORMAT_TIMESTAMP('%A', transaction_timestamp, 'Asia/Kolkata') AS day_of_week,
  IF(EXTRACT(DAYOFWEEK FROM transaction_timestamp AT TIME ZONE 'Asia/Kolkata') IN (1, 7), 1, 0) AS is_weekend,
  IF(EXTRACT(HOUR FROM transaction_timestamp AT TIME ZONE 'Asia/Kolkata') BETWEEN 0 AND 5, 1, 0) AS is_night_transaction,
  IF(h.customer_city != h.transaction_city, 1, 0) AS is_different_city,
  ROUND(COALESCE(avg_amt, c.average_transaction_amount), 2) AS customer_avg_amount,
  ROUND(SAFE_DIVIDE(amount, COALESCE(avg_amt, c.average_transaction_amount)), 2) AS amount_to_avg_ratio
FROM h
JOIN fraud_detection.customers c USING (customer_id);

-- Chronological splits (never randomly split time-series fraud data!)
CREATE OR REPLACE TABLE fraud_detection.training_data AS
SELECT * FROM fraud_detection.transaction_features
WHERE DATE(transaction_timestamp, 'Asia/Kolkata') < '2026-08-01';

CREATE OR REPLACE TABLE fraud_detection.validation_data AS
SELECT * FROM fraud_detection.transaction_features
WHERE DATE(transaction_timestamp, 'Asia/Kolkata') BETWEEN '2026-08-01' AND '2026-09-15';

CREATE OR REPLACE TABLE fraud_detection.testing_data AS
SELECT * FROM fraud_detection.transaction_features
WHERE DATE(transaction_timestamp, 'Asia/Kolkata') >= '2026-09-16';
```

> **Teaching Moment:** Explain **two critical ML best practices** demonstrated here:
> 1. **Preventing Data Leakage:** `RANGE BETWEEN ... AND 1 PRECEDING` guarantees that a transaction never sees itself or future transactions when calculating `customer_avg_amount` or `transactions_last_24h`.
> 2. **Chronological Splitting:** Random splits leak future customer behavior into the past. Training on Jan–Jul, validating on Aug–mid-Sep, and testing on late-Sep–Oct mimics real production.

---

### Step 2.3: Train the Logistic Regression Model (`sql/01_train.sql` — Part 3)
Run this query in BigQuery Studio:

```sql
CREATE OR REPLACE MODEL fraud_detection.fraud_logistic_model
OPTIONS(
  MODEL_TYPE = 'LOGISTIC_REG',
  INPUT_LABEL_COLS = ['is_fraud'],
  AUTO_CLASS_WEIGHTS = TRUE,
  DATA_SPLIT_METHOD = 'NO_SPLIT',
  MAX_ITERATIONS = 50,
  MODEL_REGISTRY = 'VERTEX_AI',
  VERTEX_AI_MODEL_ID = 'fraud_logistic_model'
) AS
SELECT
  amount, transaction_hour, day_of_week, is_weekend, is_night_transaction,
  merchant_category, transaction_type, device_type, is_international,
  distance_from_home_km, is_different_city, customer_avg_amount,
  amount_to_avg_ratio, transactions_last_24h, is_fraud
FROM fraud_detection.training_data;
```

> **Why `AUTO_CLASS_WEIGHTS = TRUE`?** Only ~2% of transactions are fraud. Without class weights, a lazy model predicting "not fraud" 100% of the time would get 98% accuracy while catching 0% of fraud!

---

### Step 2.4: Evaluate the Model (`sql/03_evaluate.sql`)
Run these queries in BigQuery Studio and discuss the results with students:

```sql
-- 1. Check class balance (~2% fraud)
SELECT is_fraud, COUNT(*) AS n
FROM fraud_detection.credit_card_transactions
GROUP BY 1;

-- 2. Validation metrics at threshold 0.5
SELECT * FROM ML.EVALUATE(
  MODEL fraud_detection.fraud_logistic_model,
  TABLE fraud_detection.validation_data,
  STRUCT(0.5 AS threshold)
);

-- 3. Validation confusion matrix (TP, FP, TN, FN)
SELECT * FROM ML.CONFUSION_MATRIX(
  MODEL fraud_detection.fraud_logistic_model,
  TABLE fraud_detection.validation_data,
  STRUCT(0.5 AS threshold)
);

-- 4. Final Test evaluation (only run AFTER choosing threshold on validation)
SELECT * FROM ML.EVALUATE(
  MODEL fraud_detection.fraud_logistic_model,
  TABLE fraud_detection.testing_data,
  STRUCT(0.5 AS threshold)
);
```

> **Teaching Moment:** Point out why **Recall** (catching actual fraud) and **Precision** (avoiding false alarms for real customers) matter far more than Accuracy on imbalanced datasets.

---

### Step 2.5: Create Serving Table & Analytical Views (`sql/02_serving.sql`)
Run this query to prepare the real-time sink table and Looker Studio views:

```sql
-- Append-only sink table written by Dataflow
CREATE TABLE IF NOT EXISTS fraud_detection.transaction_predictions (
  transaction_id STRING,
  customer_id STRING,
  transaction_timestamp TIMESTAMP,
  amount FLOAT64,
  merchant_category STRING,
  transaction_type STRING,
  customer_city STRING,
  transaction_city STRING,
  device_type STRING,
  is_international INT64,
  distance_from_home_km FLOAT64,
  transaction_hour INT64,
  day_of_week STRING,
  is_weekend INT64,
  is_night_transaction INT64,
  is_different_city INT64,
  customer_avg_amount FLOAT64,
  amount_to_avg_ratio FLOAT64,
  transactions_last_24h INT64,
  predicted_is_fraud INT64,
  fraud_probability FLOAT64,
  risk_level STRING,
  prediction_timestamp TIMESTAMP,
  model_version STRING
)
PARTITION BY DATE(transaction_timestamp)
CLUSTER BY customer_id;

-- Deduplicated view (keeps latest prediction per transaction_id)
CREATE OR REPLACE VIEW fraud_detection.unique_predictions AS
SELECT * FROM fraud_detection.transaction_predictions
QUALIFY ROW_NUMBER() OVER (PARTITION BY transaction_id ORDER BY prediction_timestamp DESC) = 1;

-- Daily KPI summary for Looker Studio
CREATE OR REPLACE VIEW fraud_detection.fraud_daily_summary AS
SELECT
  DATE(transaction_timestamp, 'Asia/Kolkata') AS transaction_date,
  COUNT(*) AS total_transactions,
  COUNTIF(predicted_is_fraud = 1) AS fraud_predictions,
  SUM(amount) AS total_amount,
  SUM(IF(predicted_is_fraud = 1, amount, 0)) AS suspected_fraud_amount,
  SAFE_DIVIDE(COUNTIF(predicted_is_fraud = 1), COUNT(*)) * 100 AS predicted_fraud_percentage
FROM fraud_detection.unique_predictions
GROUP BY 1;

-- Alerts-only view
CREATE OR REPLACE VIEW fraud_detection.fraud_alerts_view AS
SELECT * FROM fraud_detection.unique_predictions
WHERE predicted_is_fraud = 1;
```

---

## 4. Phase 3 — Export & Deploy Model to Vertex AI (Console)

> **Why export to GCS first?** BigQuery ML's automatic Vertex AI registration attaches an `explanationSpec` (Sampled Shapley) that can hit a TensorFlow GraphDef version mismatch during endpoint deployment (`VarHandleOp debug_name` error). Exporting to GCS and importing with the standard TensorFlow 2 serving container avoids this cleanly.

### Step 3.1: Export Model from BigQuery to Cloud Storage
In BigQuery Studio, run (replace `<YOUR_PROJECT_ID>`):

```sql
EXPORT MODEL fraud_detection.fraud_logistic_model
OPTIONS(URI = 'gs://<YOUR_PROJECT_ID>-fraud-dataflow/models/fraud_logistic_model');
```

### Step 3.2: Import the Model in Vertex AI Model Registry
1. Go to **Vertex AI → Model Registry** (make sure region at top is **`us-central1`**).
2. Click **Import**:
   - **Name:** `fraud-logistic-serving`
   - **Region:** `us-central1`
   - Click **Continue**.
3. **Model settings:**
   - Select **Import model artifacts into a new prebuilt container**.
   - **Model framework:** `TensorFlow`
   - **Model framework version:** `2.15` (CPU)
   - **Model artifact location:** Browse to `gs://<YOUR_PROJECT_ID>-fraud-dataflow/models/fraud_logistic_model`
4. Leave Explainability **disabled** and click **Import**.

### Step 3.3: Deploy to a Vertex AI Endpoint
1. Once imported, click **`fraud-logistic-serving` → Deploy & Test → Deploy to endpoint**.
2. **Create new endpoint:**
   - **Endpoint name:** `fraud-detection-endpoint`
   - **Region:** `us-central1`
   - Click **Continue**.
3. **Model settings:**
   - **Traffic split:** `100%`
   - **Minimum number of compute nodes:** `1`
   - **Maximum number of compute nodes:** `1`
   - **Machine type:** `n1-standard-2`
4. Click **Deploy** (takes ~5–10 minutes). Note the numeric **Endpoint ID** shown on the endpoint page.

### Step 3.4: Test the Endpoint in the Console
1. On the **Vertex AI → Online Prediction → `fraud-detection-endpoint`** page, click **Deploy & Test** (or **Test your model**).
2. Paste the JSON from `test_model.json` (one suspicious ₹85,000 Dubai night transaction and one normal ₹1,500 local Grocery transaction) and click **Predict**.
3. Show students the live response:
   - Transaction 1 → `predicted_is_fraud: ["1"]`, `is_fraud_probs: [~0.9999, ~0.0001]`
   - Transaction 2 → `predicted_is_fraud: ["0"]`, `is_fraud_probs: [~0.02, ~0.98]`

---

## 5. Phase 4 — Launch Real-Time Dataflow Pipeline & Simulate Traffic

Open **Cloud Shell** (top-right terminal icon `>_` in the Google Cloud Console) and clone/upload this repository.

### Step 4.1: Install Python Dependencies
```bash
export PROJECT_ID=$(gcloud config get-value project)
export ENDPOINT_ID=<YOUR_NUMERIC_ENDPOINT_ID>

python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### Step 4.2: Launch the Streaming Dataflow Pipeline
Run `src/pipeline.py` directly (no `.sh` script needed):

```bash
python src/pipeline.py \
  --app_project="$PROJECT_ID" \
  --endpoint_id="$ENDPOINT_ID" \
  --threshold=0.5 \
  --runner=DataflowRunner \
  --project="$PROJECT_ID" \
  --region=us-central1 \
  --job_name="fraud-streaming-$(date +%s)" \
  --temp_location="gs://${PROJECT_ID}-fraud-dataflow/temp" \
  --staging_location="gs://${PROJECT_ID}-fraud-dataflow/staging" \
  --service_account_email="fraud-dataflow-sa@${PROJECT_ID}.iam.gserviceaccount.com" \
  --requirements_file=requirements.txt \
  --save_main_session \
  --streaming \
  --num_workers=1 \
  --max_num_workers=2 \
  --worker_machine_type=n1-standard-2
```

> **Showcase to Students:** Open **Dataflow → Jobs** in the Console, click the running job, and show the **Job Graph**:
> `Read (Pub/Sub)` → `Process (BigQuery history + 14 features + Vertex AI)` → branches into `Store (BigQuery)`, `Alerts (Pub/Sub)`, and `Errors (Pub/Sub)`.

### Step 4.3: Simulate Live Transactions
Open a **second Cloud Shell tab** and run:
```bash
source .venv/bin/activate
export PROJECT_ID=$(gcloud config get-value project)
python src/generator.py --project "$PROJECT_ID" --count 50 --interval 2
```

### Step 4.4: Demonstrate Error Handling (Malformed Input)
In the Console, go to **Pub/Sub → Topics → `credit-card-transactions` → Messages → Publish Message**:
- **Message body:** `not-json`
- **Attribute:** key `transaction_id`, value `invalid-test-001`
- Click **Publish**.

---

## 6. Phase 5 — Verify Results Live in the Console

1. **BigQuery Predictions:** Go to **BigQuery → Studio** and run:
   ```sql
   SELECT transaction_id, customer_id, amount, predicted_is_fraud,
          ROUND(fraud_probability, 4) AS prob, risk_level, prediction_timestamp
   FROM fraud_detection.unique_predictions
   ORDER BY prediction_timestamp DESC
   LIMIT 20;
   ```
2. **Fraud Alerts (Pub/Sub):** Go to **Pub/Sub → Subscriptions → `fraud-alerts-sub` → Messages → Pull**. Show students the enriched JSON alert for flagged transactions.
3. **Processing Errors (Pub/Sub):** Go to **Pub/Sub → Subscriptions → `fraud-processing-errors-sub` → Messages → Pull**. Show students the captured `{"stage": "parse", "error": "...", "message": "not-json"}` dead-letter message.

---

## 7. Phase 6 — Build the Looker Studio Dashboard

1. Open [Looker Studio](https://lookerstudio.google.com/) → **Create → Report**.
2. Add **BigQuery** data source → `<YOUR_PROJECT_ID>` → `fraud_detection` → **`fraud_daily_summary`**:
   - Add **Scorecards** for:
     - `total_transactions` (SUM)
     - `fraud_predictions` (SUM)
     - `suspected_fraud_amount` (SUM)
     - **Overall Fraud Rate** (Calculated Field): `SUM(fraud_predictions) / SUM(total_transactions)`
3. Add a second **BigQuery** data source → **`unique_predictions`**:
   - Add a **Pie/Donut Chart** by `risk_level` (`LOW`, `MEDIUM`, `HIGH`, `CRITICAL`).
   - Add a **Time Series Chart** of `transaction_timestamp` broken down by `predicted_is_fraud`.
   - Add a **Table** of recent flagged transactions (`transaction_id`, `customer_id`, `amount`, `merchant_category`, `transaction_city`, `fraud_probability`, `risk_level`).
4. Add a **Date Range Control** at the top of the report.

---

## 8. Phase 7 — Cleanup (Avoid Idle Charges)

Both **Dataflow** and **Vertex AI Endpoints** bill per hour while running. After class:
1. Stop `generator.py` (`Ctrl+C`).
2. **Dataflow → Jobs → select your job → Stop → Drain** (wait until state is `Drained`).
3. **Vertex AI → Online Prediction → `fraud-detection-endpoint` → click the deployed model → Undeploy** (and optionally delete the endpoint).
4. Optionally delete the Pub/Sub topics/subscriptions, GCS bucket, and BigQuery `fraud_detection` dataset if you no longer need them.
