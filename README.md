# End-to-end real-time credit card fraud detection on Google Cloud

## 1. Introduction and goal
A bank needs to flag suspicious transactions as they arrive. Build a teaching proof of concept that trains a supervised binary classifier on synthetic historical transactions, serves it via Vertex AI and integrates predictions into a streaming data pipeline. Class 1 means suspected fraud, not confirmed fraud. Class 0 means not flagged. No real card numbers or personal information are required.

## 2. Requirements and acceptance criteria
Generate 100,000 historical transactions and 5,000 customers; train Logistic Regression only; use chronological validation and test sets; deploy an authenticated endpoint; publish raw JSON events; enrich them using BigQuery only (no Firestore); predict and persist results; publish alerts and errors; visualize results. Acceptance: successful endpoint test, at least one stored prediction, alert for a flagged event, error for malformed input, and a dashboard showing counts and amounts. No hard latency SLA is promised.

## 3. Architecture
```mermaid
flowchart TD
 H[BigQuery historical transactions] --> F[SQL feature engineering]
 F --> M[BigQuery ML Logistic Regression]
 M --> R[Vertex AI Model Registry]
 R --> E[Vertex AI Endpoint]
 G[Python simulator] --> P[Pub/Sub input]
 P --> D[Dataflow Apache Beam]
 H --> D
 D --> E
 E --> D
 D --> B[BigQuery predictions]
 B --> D
 D --> A[Pub/Sub fraud alerts]
 D --> X[Pub/Sub errors]
 B --> L[Looker Studio]
```
Training is offline; inference is online. The simulator publishes raw attributes; Dataflow computes the same features used in training. BigQuery stores history and results. Pub/Sub decouples producer and consumer. The diagram shows logical dependencies, not transactional guarantees.

## 4. Prerequisites
Billing-enabled GCP project, Cloud Shell or Linux, Python 3.11, gcloud and bq CLI, permission to enable APIs, create resources and grant IAM. Use BigQuery US and Vertex/Dataflow us-central1. In Cloud Shell run `gcloud auth list`; locally use `gcloud auth login` and `gcloud auth application-default login`. Never commit credentials. The example project is configurable; existing endpoint ID from the earlier exercise is 9222629316750213120, but its readiness is not confirmed.

```bash
export PROJECT_ID=$(gcloud config get-value project)
export ENDPOINT_ID=9222629316750213120 # replace if using a different endpoint
python3.11 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
bash scripts/setup.sh
```
The setup script creates topics, subscriptions, bucket and worker account. It grants broad project-level demo roles; restrict these to specific datasets/topics in production. The launching identity also needs Dataflow job creation permissions and `roles/iam.serviceAccountUser` on the worker account. If needed, grant the latter explicitly using `gcloud iam service-accounts add-iam-policy-binding fraud-dataflow-sa@$PROJECT_ID.iam.gserviceaccount.com --member="user:$(gcloud config get-value account)" --role=roles/iam.serviceAccountUser`.

## 5. Historical data, feature engineering and training
Run `bash scripts/train.sh` for a fresh lab. **Do not run it against an existing project unless you intend to replace the historical data and retrain the model.** Existing deployments do not automatically switch to a newly registered model version. For an existing trained model, run only `bq --location=US query --use_legacy_sql=false < sql/02_serving.sql` and verify schema compatibility.

The training script creates materialized random seeds to avoid repeated volatile RAND evaluation, partitions transactions by date and clusters by customer. Dates are January–October 2026; the fraud label is synthetic, with approximately 2% positives. Synthetic geographic distances and patterns are not realistic ground truth. Training uses January–July, validation August 1–September 15, testing September 16 onward. History windows exclude the current timestamp and all future events.

| Feature | Meaning |
|---|---|
| amount | INR transaction amount |
| transaction_hour, day_of_week | Local time in Asia/Kolkata |
| is_weekend, is_night_transaction | Saturday/Sunday, midnight–5 AM |
| merchant_category, transaction_type, device_type | Categorical inputs |
| is_international, distance_from_home_km, is_different_city | Location signals |
| customer_avg_amount | Average of earlier transactions, baseline if none |
| amount_to_avg_ratio | Current amount divided by historical average |
| transactions_last_24h | Earlier events in rolling 24 hours |

Logistic Regression computes a sigmoid score `1/(1+exp(-z))` from weighted features. BigQuery ML handles categorical encoding. Automatic class weights address imbalance but scores may not be calibrated probabilities. Precision = TP/(TP+FP), recall = TP/(TP+FN), F1 = harmonic mean, ROC AUC = ranking quality. Accuracy alone is misleading with rare fraud. The evaluation script uses a fixed teaching threshold of 0.5; if tuning, compare thresholds on validation before running the test query. Do not tune on test data.

## 6. Model registration and deployment
The training SQL registers the model in Vertex AI. For an existing unregistered model use `ALTER MODEL fraud_detection.fraud_logistic_model SET OPTIONS(vertex_ai_model_id='fraud_logistic_model');` or the BigQuery Registry tab. Check the registry in us-central1. Create an endpoint only if you do not already have one:
```bash
gcloud ai endpoints create --region=us-central1 --display-name=fraud-detection-endpoint
gcloud ai endpoints list --region=us-central1
# export ENDPOINT_ID=<actual numeric endpoint ID>
gcloud ai endpoints describe "$ENDPOINT_ID" --region=us-central1 --format='json(deployedModels,trafficSplit)'
```
If no model is deployed, run `bash scripts/deploy_model.sh`. Confirm the registered ID and desired version first; use the console to select a specific version if necessary. If already deployed, do not deploy again. Confirm Logistic Regression receives 100% of traffic and deployment has completed. If traffic is missing, use the console to edit traffic allocation. Test using `bash scripts/test_endpoint.sh`. The JSON includes two example transactions. If curl sends a filename rather than its contents, use `--data-binary @test_model.json`. If `traffic_split not set`, inspect deployment and allocate traffic. If input type mismatch or unknown output format, inspect the model serving schema and actual response and adapt the feature serialization or `score()` parser. This is a mandatory gate before streaming deployment; the endpoint has not been tested here.

## 7. Streaming ingestion and processing
`src/generator.py` reads customers once and publishes a bounded number of raw events with unique transaction IDs. No fraud label is sent. Ten percent of events have suspicious patterns for demonstration. The simulator uses current UTC timestamps. Run after the pipeline is ready:
```bash
python src/generator.py --project "$PROJECT_ID" --count 100 --interval 2
```
The Beam DoFn creates clients in setup, validates messages, queries historical and previously visible streaming events using parameterized SQL, computes 14 features, calls the endpoint and emits predictions. It uses strict event-time cutoffs and deduplicates history by transaction ID. Failed events go to an error topic; BigQuery insert failures also go there. All predictions are stored; flagged events are independently published to alerts. No atomic transaction spans these outputs.

## 8. Deploy and automate
For a local smoke test (stop before launching Dataflow):
```bash
python src/pipeline.py --app_project="$PROJECT_ID" --endpoint_id="$ENDPOINT_ID" --runner=DirectRunner --streaming --temp_location="gs://${PROJECT_ID}-fraud-dataflow/temp"
```
For remote execution run `bash scripts/deploy_pipeline.sh`. Explicit custom arguments are passed into the DoFn, so workers do not depend on local environment variables. Wait until the Dataflow job is Running, then start the generator in another terminal. Dataflow stages dependencies from requirements.txt. The scripts automate provisioning, training, deployment, testing and controlled shutdown; they are intentionally separate so expensive steps require deliberate execution. For CI/CD, run Python compile and shell syntax checks on pull requests, then use a manually approved deployment job with a short-lived workload identity or service account impersonation. Do not automatically retrain or redeploy on every commit. Pin all transitive dependencies after testing for reproducible builds.

## 9. Validate and monitor
```sql
SELECT * FROM fraud_detection.unique_predictions ORDER BY prediction_timestamp DESC LIMIT 20;
SELECT * FROM fraud_detection.fraud_daily_summary ORDER BY transaction_date DESC;
SELECT risk_level, COUNT(*) n FROM fraud_detection.unique_predictions GROUP BY 1;
```
```bash
gcloud pubsub subscriptions pull fraud-alerts-sub --limit=5 --auto-ack
gcloud pubsub subscriptions pull fraud-processing-errors-sub --limit=5 --auto-ack
gcloud pubsub topics publish credit-card-transactions --message='not-json' --attribute=transaction_id=invalid-test-001
```
Monitor Dataflow system lag, backlog, worker logs, Pub/Sub oldest unacked age, Vertex prediction errors and latency, BigQuery query volume and billing. Alert on sustained errors/backlog using Cloud Monitoring policies configured for your project. For automated notifications, the alert topic is the integration point for a downstream subscriber (email/SMS integration is not included). Use a separate test subscription when inspecting incoming messages to avoid stealing events from Dataflow.

## 10. Dashboard
In Looker Studio create a report, add BigQuery data source `fraud_detection.fraud_daily_summary`, and add scorecards for total transactions, fraud predictions and suspected fraud amount. Use `unique_predictions` for risk distribution, time series and transaction details. Calculate overall fraud rate as SUM(fraud_predictions)/SUM(total_transactions), not the average of daily percentages. Set a date filter and refresh policy. Dashboard is configured manually; no hosted dashboard is created by this package.

## 11. Limitations and production improvements
One query and one inference request per event; at 1 event/sec up to 86,400 queries/day. BigQuery is analytical, not an operational feature store. History can lag due to concurrent processing and streaming visibility; failed predictions are absent from history. Alerts and writes can be duplicated or diverge; the dedup view is for analytics, not exactly-once guarantees. For production, use Beam keyed state/event-time ordering, batch queries/inference, durable raw event storage, idempotent sinks, retries with backoff and replay, model monitoring and calibrated thresholds. Do not use this synthetic model to block real payments. No production SLA or accuracy is claimed.

## 12. Cleanup
Stop generator. Set JOB_ID from Dataflow console and DEPLOYED_MODEL_ID from endpoint describe. Run `CONFIRM_STOP=YES bash scripts/cleanup.sh` to drain; wait for completion, then execute the printed undeploy command. Endpoint replicas incur costs while idle. Delete unused topics/subscriptions, endpoint, staging bucket and dataset only after confirming they are not shared and backing up needed data. Avoid deleting the existing project. Set billing budgets and alerts; they do not cap spend.

## 13. References
- https://cloud.google.com/blog/products/data-analytics/how-to-build-a-fraud-detection-solution
- https://cloud.google.com/bigquery/docs/managing-models-vertex
- https://cloud.google.com/vertex-ai/docs/predictions/get-online-predictions
- https://cloud.google.com/dataflow/docs
- https://beam.apache.org/documentation/

## 14. Source code appendix
The ZIP contains the same source files separately. The standalone Markdown includes every file below for copy/paste. Python syntax compilation and shell syntax checks were performed; no GCP deployment, SQL execution or live endpoint validation was performed.

### `sql/01_train.sql`

```sql
CREATE SCHEMA IF NOT EXISTS fraud_detection OPTIONS(location='US');
CREATE OR REPLACE TABLE fraud_detection.customers AS
SELECT FORMAT('CUST%05d',id) customer_id, ['Guntur','Hyderabad','Mumbai'][OFFSET(MOD(id,3))] customer_city, CAST(500+MOD(id*137,9500) AS FLOAT64) average_transaction_amount FROM UNNEST(GENERATE_ARRAY(1,5000)) id;
CREATE TEMP TABLE seed AS SELECT id, FORMAT('CUST%05d',1+CAST(FLOOR(RAND()*5000) AS INT64)) customer_id, IF(RAND()<0.02,1,0) is_fraud, RAND() r, RAND() r2, RAND() r3, RAND() r4, RAND() r5 FROM UNNEST(GENERATE_ARRAY(1,100000)) id;
CREATE TEMP TABLE details AS SELECT s.*, c.customer_city, ROUND(IF(is_fraud=1 AND r<0.75,10000+r2*90000,50+r2*c.average_transaction_amount*3),2) amount, IF(is_fraud=1 AND r3<0.65,CAST(FLOOR(r4*6) AS INT64),MOD(id,24)) hr, IF(is_fraud=1 AND r4<0.4 OR is_fraud=0 AND r4<0.03,1,0) is_international, ROUND(IF(is_fraud=1 AND r5<0.7,100+r2*1900,r2*150),2) distance_from_home_km, IF(is_fraud=1 AND r3<0.75,'Online',['Online','POS','ATM'][OFFSET(MOD(id,3))]) transaction_type FROM seed s JOIN fraud_detection.customers c USING(customer_id);
CREATE OR REPLACE TABLE fraud_detection.credit_card_transactions PARTITION BY DATE(transaction_timestamp) CLUSTER BY customer_id AS
SELECT FORMAT('TXN%07d',id) transaction_id, customer_id, TIMESTAMP(DATETIME(DATE_ADD(DATE '2026-01-01',INTERVAL MOD(id,304) DAY),TIME(hr,MOD(DIV(id,24),60),MOD(id,60))),'Asia/Kolkata') transaction_timestamp, amount, ['Grocery','Electronics','Shopping','Restaurant','Fuel','Travel','Entertainment'][OFFSET(MOD(id,7))] merchant_category, transaction_type, customer_city, IF(is_international=1,'Dubai',IF(distance_from_home_km<50,customer_city,'Pune')) transaction_city, CASE transaction_type WHEN 'POS' THEN 'POS Terminal' WHEN 'ATM' THEN 'ATM Machine' ELSE ['Mobile','Desktop','Tablet'][OFFSET(MOD(id,3))] END device_type, is_international,distance_from_home_km,is_fraud FROM details;
CREATE OR REPLACE TABLE fraud_detection.transaction_features AS
WITH h AS (SELECT t.*, AVG(amount) OVER(PARTITION BY customer_id ORDER BY UNIX_MICROS(transaction_timestamp) RANGE BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) avg_amt, COUNT(*) OVER(PARTITION BY customer_id ORDER BY UNIX_MICROS(transaction_timestamp) RANGE BETWEEN 86400000000 PRECEDING AND 1 PRECEDING) transactions_last_24h FROM fraud_detection.credit_card_transactions t)
SELECT h.* EXCEPT(avg_amt), EXTRACT(HOUR FROM transaction_timestamp AT TIME ZONE 'Asia/Kolkata') transaction_hour, FORMAT_TIMESTAMP('%A',transaction_timestamp,'Asia/Kolkata') day_of_week, IF(EXTRACT(DAYOFWEEK FROM transaction_timestamp AT TIME ZONE 'Asia/Kolkata') IN (1,7),1,0) is_weekend, IF(EXTRACT(HOUR FROM transaction_timestamp AT TIME ZONE 'Asia/Kolkata') BETWEEN 0 AND 5,1,0) is_night_transaction, IF(h.customer_city!=h.transaction_city,1,0) is_different_city, ROUND(COALESCE(avg_amt,c.average_transaction_amount),2) customer_avg_amount, ROUND(SAFE_DIVIDE(amount,COALESCE(avg_amt,c.average_transaction_amount)),2) amount_to_avg_ratio FROM h JOIN fraud_detection.customers c USING(customer_id);
CREATE OR REPLACE TABLE fraud_detection.training_data AS SELECT * FROM fraud_detection.transaction_features WHERE DATE(transaction_timestamp,'Asia/Kolkata')<'2026-08-01';
CREATE OR REPLACE TABLE fraud_detection.validation_data AS SELECT * FROM fraud_detection.transaction_features WHERE DATE(transaction_timestamp,'Asia/Kolkata') BETWEEN '2026-08-01' AND '2026-09-15';
CREATE OR REPLACE TABLE fraud_detection.testing_data AS SELECT * FROM fraud_detection.transaction_features WHERE DATE(transaction_timestamp,'Asia/Kolkata')>='2026-09-16';
CREATE OR REPLACE MODEL fraud_detection.fraud_logistic_model OPTIONS(MODEL_TYPE='LOGISTIC_REG',INPUT_LABEL_COLS=['is_fraud'],AUTO_CLASS_WEIGHTS=TRUE,DATA_SPLIT_METHOD='NO_SPLIT',MAX_ITERATIONS=50,MODEL_REGISTRY='VERTEX_AI',VERTEX_AI_MODEL_ID='fraud_logistic_model') AS SELECT amount,transaction_hour,day_of_week,is_weekend,is_night_transaction,merchant_category,transaction_type,device_type,is_international,distance_from_home_km,is_different_city,customer_avg_amount,amount_to_avg_ratio,transactions_last_24h,is_fraud FROM fraud_detection.training_data;
```

### `sql/02_serving.sql`

```sql
CREATE TABLE IF NOT EXISTS fraud_detection.transaction_predictions (transaction_id STRING,customer_id STRING,transaction_timestamp TIMESTAMP,amount FLOAT64,merchant_category STRING,transaction_type STRING,customer_city STRING,transaction_city STRING,device_type STRING,is_international INT64,distance_from_home_km FLOAT64,transaction_hour INT64,day_of_week STRING,is_weekend INT64,is_night_transaction INT64,is_different_city INT64,customer_avg_amount FLOAT64,amount_to_avg_ratio FLOAT64,transactions_last_24h INT64,predicted_is_fraud INT64,fraud_probability FLOAT64,risk_level STRING,prediction_timestamp TIMESTAMP,model_version STRING) PARTITION BY DATE(transaction_timestamp) CLUSTER BY customer_id;
CREATE OR REPLACE VIEW fraud_detection.unique_predictions AS SELECT * FROM fraud_detection.transaction_predictions QUALIFY ROW_NUMBER() OVER(PARTITION BY transaction_id ORDER BY prediction_timestamp DESC)=1;
CREATE OR REPLACE VIEW fraud_detection.fraud_daily_summary AS SELECT DATE(transaction_timestamp,'Asia/Kolkata') transaction_date, COUNT(*) total_transactions, COUNTIF(predicted_is_fraud=1) fraud_predictions, SUM(amount) total_amount, SUM(IF(predicted_is_fraud=1,amount,0)) suspected_fraud_amount, SAFE_DIVIDE(COUNTIF(predicted_is_fraud=1),COUNT(*))*100 predicted_fraud_percentage FROM fraud_detection.unique_predictions GROUP BY 1;
CREATE OR REPLACE VIEW fraud_detection.fraud_alerts_view AS SELECT * FROM fraud_detection.unique_predictions WHERE predicted_is_fraud=1;
```

### `sql/03_evaluate.sql`

```sql
SELECT is_fraud,COUNT(*) n FROM fraud_detection.credit_card_transactions GROUP BY 1;
SELECT * FROM ML.EVALUATE(MODEL fraud_detection.fraud_logistic_model,TABLE fraud_detection.validation_data,STRUCT(0.5 AS threshold));
SELECT * FROM ML.CONFUSION_MATRIX(MODEL fraud_detection.fraud_logistic_model,TABLE fraud_detection.validation_data,STRUCT(0.5 AS threshold));
-- Run test only after choosing threshold on validation.
SELECT * FROM ML.EVALUATE(MODEL fraud_detection.fraud_logistic_model,TABLE fraud_detection.testing_data,STRUCT(0.5 AS threshold));
```

### `requirements.txt`

```text
apache-beam[gcp]==2.69.0
google-cloud-aiplatform
google-cloud-bigquery
google-cloud-pubsub
```

### `test_model.json`

```json
{
  "instances": [
    {
      "amount": 85000.0,
      "transaction_hour": 2,
      "day_of_week": "Monday",
      "is_weekend": 0,
      "is_night_transaction": 1,
      "merchant_category": "Electronics",
      "transaction_type": "Online",
      "device_type": "Mobile",
      "is_international": 1,
      "distance_from_home_km": 1500.0,
      "is_different_city": 1,
      "customer_avg_amount": 3000.0,
      "amount_to_avg_ratio": 28.33,
      "transactions_last_24h": 5
    },
    {
      "amount": 1500.0,
      "transaction_hour": 11,
      "day_of_week": "Monday",
      "is_weekend": 0,
      "is_night_transaction": 0,
      "merchant_category": "Grocery",
      "transaction_type": "POS",
      "device_type": "POS Terminal",
      "is_international": 0,
      "distance_from_home_km": 5.0,
      "is_different_city": 0,
      "customer_avg_amount": 3000.0,
      "amount_to_avg_ratio": 0.5,
      "transactions_last_24h": 0
    }
  ]
}
```

### `src/generator.py`

```python
import argparse, json, random, time, uuid
from datetime import datetime, timezone
from google.cloud import bigquery, pubsub_v1

def main():
    p=argparse.ArgumentParser(); p.add_argument('--project',required=True); p.add_argument('--count',type=int,default=100); p.add_argument('--interval',type=float,default=2); a=p.parse_args()
    customers=list(bigquery.Client(project=a.project,location='US').query(f'SELECT * FROM `{a.project}.fraud_detection.customers`').result())
    pub=pubsub_v1.PublisherClient(); topic=pub.topic_path(a.project,'credit-card-transactions')
    for _ in range(a.count):
        c=random.choice(customers); suspicious=random.random()<.1
        kind='Online' if suspicious else random.choice(['Online','POS','ATM'])
        international=int(random.random()<(.4 if suspicious else .03)); distance=round(random.uniform(100,2000) if suspicious else random.uniform(0,150),2)
        row=dict(transaction_id='TXN-'+uuid.uuid4().hex,customer_id=c.customer_id,transaction_timestamp=datetime.now(timezone.utc).isoformat(),amount=round(random.uniform(10000,100000) if suspicious else random.uniform(50,50+3*c.average_transaction_amount),2),merchant_category=random.choice(['Grocery','Electronics','Shopping','Restaurant','Fuel','Travel','Entertainment']),transaction_type=kind,customer_city=c.customer_city,transaction_city='Dubai' if international else c.customer_city if distance<50 else 'Pune',device_type={'POS':'POS Terminal','ATM':'ATM Machine'}.get(kind,random.choice(['Mobile','Desktop','Tablet'])),is_international=international,distance_from_home_km=distance)
        print(pub.publish(topic,json.dumps(row).encode(),transaction_id=row['transaction_id']).result(timeout=30),row)
        time.sleep(a.interval)
if __name__=='__main__': main()
```

### `src/pipeline.py`

```python
import argparse, json, math
from datetime import datetime, timezone
from zoneinfo import ZoneInfo
import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
from google.cloud import bigquery, aiplatform

FEATURES='amount transaction_hour day_of_week is_weekend is_night_transaction merchant_category transaction_type device_type is_international distance_from_home_km is_different_city customer_avg_amount amount_to_avg_ratio transactions_last_24h'.split()
RAW='transaction_id customer_id transaction_timestamp amount merchant_category transaction_type customer_city transaction_city device_type is_international distance_from_home_km'.split()

def score(pred):
    if 'predicted_is_fraud_probs' in pred:
        for item in pred['predicted_is_fraud_probs']:
            if isinstance(item,dict) and str(item['label'])=='1': return float(item['prob'])
    for labels, scores in [('classes','scores'),('labels','probabilities'),('predicted_is_fraud_labels','predicted_is_fraud_probs')]:
        if labels in pred and scores in pred:
            for label,value in zip(pred[labels],pred[scores]):
                if str(label)=='1': return float(value)
    raise ValueError(f'Unrecognized serving response: {pred}')

class Process(beam.DoFn):
    def __init__(self,project,region,endpoint,threshold):
        self.project=project; self.region=region; self.endpoint_id=endpoint; self.threshold=threshold
    def setup(self):
        self.bq=bigquery.Client(project=self.project,location='US')
        self.endpoint=aiplatform.Endpoint(f'projects/{self.project}/locations/{self.region}/endpoints/{self.endpoint_id}')
    def process(self,message):
        stage='parse'
        try:
            raw=json.loads(message.decode()); row={k:raw[k] for k in RAW}
            ts=datetime.fromisoformat(row['transaction_timestamp'].replace('Z','+00:00'))
            if ts.tzinfo is None: raise ValueError('Timestamp must include timezone')
            for k in ('amount','distance_from_home_km'):
                row[k]=float(row[k]);
                if not math.isfinite(row[k]) or row[k]<0: raise ValueError(k)
            if row['amount']<=0 or row['is_international'] not in (0,1): raise ValueError('Invalid transaction')
            stage='history'; base=f'{self.project}.fraud_detection'
            query=f'''WITH history AS (
              SELECT transaction_id,amount,transaction_timestamp FROM `{base}.credit_card_transactions` WHERE customer_id=@cid AND transaction_timestamp<@ts
              UNION ALL
              SELECT transaction_id,amount,transaction_timestamp FROM `{base}.unique_predictions` WHERE customer_id=@cid AND transaction_timestamp<@ts
            ), dedup AS (SELECT * FROM history WHERE transaction_id!=@tid QUALIFY ROW_NUMBER() OVER(PARTITION BY transaction_id ORDER BY transaction_timestamp)=1), stats AS (SELECT AVG(amount) avg_amount, COUNTIF(transaction_timestamp>=TIMESTAMP_SUB(@ts,INTERVAL 24 HOUR)) recent FROM dedup)
            SELECT COALESCE(avg_amount,average_transaction_amount) avg_amount,recent FROM `{base}.customers` CROSS JOIN stats WHERE customer_id=@cid'''
            cfg=bigquery.QueryJobConfig(query_parameters=[bigquery.ScalarQueryParameter('cid','STRING',row['customer_id']),bigquery.ScalarQueryParameter('tid','STRING',row['transaction_id']),bigquery.ScalarQueryParameter('ts','TIMESTAMP',ts)])
            h=next(iter(self.bq.query(query,job_config=cfg).result(timeout=60)),None)
            if h is None: raise ValueError('Unknown customer')
            stage='features'; local=ts.astimezone(ZoneInfo('Asia/Kolkata')); avg=float(h.avg_amount)
            row.update(transaction_hour=local.hour,day_of_week=local.strftime('%A'),is_weekend=int(local.weekday()>=5),is_night_transaction=int(local.hour<6),is_different_city=int(row['customer_city']!=row['transaction_city']),customer_avg_amount=round(avg,2),amount_to_avg_ratio=round(row['amount']/avg,2),transactions_last_24h=int(h.recent))
            stage='prediction'; response=self.endpoint.predict(instances=[{k:row[k] for k in FEATURES}]); prob=score(response.predictions[0])
            if not 0<=prob<=1: raise ValueError('Invalid score')
            flag=int(prob>=self.threshold)
            row.update(predicted_is_fraud=flag,fraud_probability=prob,risk_level='LOW' if not flag else 'CRITICAL' if prob>=.9 else 'HIGH' if prob>=.7 else 'MEDIUM',prediction_timestamp=datetime.now(timezone.utc).isoformat(),model_version=str(getattr(response,'model_version_id',None) or response.deployed_model_id))
            yield row
        except Exception as e:
            yield beam.pvalue.TaggedOutput('errors',dict(stage=stage,error=str(e),message=message.decode(errors='replace')))

def encode(row): return json.dumps(row,default=str).encode()
def main():
    p=argparse.ArgumentParser(); p.add_argument('--app_project',required=True); p.add_argument('--endpoint_id',required=True); p.add_argument('--app_region',default='us-central1'); p.add_argument('--threshold',type=float,default=.5); a,rest=p.parse_known_args()
    project=a.app_project; prefix=f'projects/{project}'
    with beam.Pipeline(options=PipelineOptions(rest,streaming=True)) as pipe:
        out=(pipe | 'Read' >> beam.io.ReadFromPubSub(subscription=f'{prefix}/subscriptions/credit-card-transactions-sub',id_label='transaction_id') | 'Process' >> beam.ParDo(Process(project,a.app_region,a.endpoint_id,a.threshold)).with_outputs('errors',main='valid'))
        writes=out.valid | 'Store' >> beam.io.WriteToBigQuery(f'{project}:fraud_detection.transaction_predictions',create_disposition='CREATE_NEVER',write_disposition='WRITE_APPEND',method='STREAMING_INSERTS',insert_retry_strategy='RETRY_ON_TRANSIENT_ERROR')
        out.valid | 'Fraud only' >> beam.Filter(lambda r:r['predicted_is_fraud']==1) | 'Encode alerts' >> beam.Map(encode) | 'Alerts' >> beam.io.WriteToPubSub(f'{prefix}/topics/fraud-alerts')
        errors=writes.failed_rows_with_errors | 'Format write errors' >> beam.Map(lambda e:dict(stage='bigquery_write',error=str(e)))
        (out.errors,errors) | 'Merge errors' >> beam.Flatten() | 'Encode errors' >> beam.Map(encode) | 'Errors' >> beam.io.WriteToPubSub(f'{prefix}/topics/fraud-processing-errors')
if __name__=='__main__': main()
```

### `scripts/cleanup.sh`

```bash
#!/usr/bin/env bash
set -euo pipefail
: "${PROJECT_ID:?}" "${ENDPOINT_ID:?}" "${DEPLOYED_MODEL_ID:?}" "${JOB_ID:?}"
[[ "${CONFIRM_STOP:-}" == YES ]] || { echo 'Set CONFIRM_STOP=YES after stopping generator'; exit 1; }
gcloud dataflow jobs drain "$JOB_ID" --project="$PROJECT_ID" --region=us-central1
echo 'Wait for job to reach Drained before undeploying. Then run:'
echo "gcloud ai endpoints undeploy-model $ENDPOINT_ID --project=$PROJECT_ID --region=us-central1 --deployed-model-id=$DEPLOYED_MODEL_ID"
```

### `scripts/deploy_model.sh`

```bash
#!/usr/bin/env bash
set -euo pipefail
: "${PROJECT_ID:?}" "${ENDPOINT_ID:?create endpoint and export its ID}"
gcloud ai endpoints deploy-model "$ENDPOINT_ID" --project="$PROJECT_ID" --region=us-central1 --model="${MODEL_ID:-fraud_logistic_model}" --display-name=fraud-logistic --machine-type=n1-standard-2 --min-replica-count=1 --max-replica-count=1 --traffic-split=0=100
```

### `scripts/deploy_pipeline.sh`

```bash
#!/usr/bin/env bash
set -euo pipefail
: "${PROJECT_ID:?}" "${ENDPOINT_ID:?}"
cd "$(dirname "$0")/.."
python src/pipeline.py --app_project="$PROJECT_ID" --endpoint_id="$ENDPOINT_ID" --threshold="${THRESHOLD:-0.5}" --runner=DataflowRunner --project="$PROJECT_ID" --region=us-central1 --job_name="fraud-streaming-$(date +%s)" --temp_location="gs://${PROJECT_ID}-fraud-dataflow/temp" --staging_location="gs://${PROJECT_ID}-fraud-dataflow/staging" --service_account_email="fraud-dataflow-sa@${PROJECT_ID}.iam.gserviceaccount.com" --requirements_file=requirements.txt --save_main_session --streaming --num_workers=1 --max_num_workers=2 --worker_machine_type=n1-standard-2
```

### `scripts/setup.sh`

```bash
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
```

### `scripts/test_endpoint.sh`

```bash
#!/usr/bin/env bash
set -euo pipefail
: "${PROJECT_ID:?}" "${ENDPOINT_ID:?}"
cd "$(dirname "$0")/.."
curl --fail-with-body -sS -H "Authorization: Bearer $(gcloud auth print-access-token)" -H 'Content-Type: application/json' "https://us-central1-aiplatform.googleapis.com/v1/projects/${PROJECT_ID}/locations/us-central1/endpoints/${ENDPOINT_ID}:predict" --data-binary @test_model.json
```

### `scripts/train.sh`

```bash
#!/usr/bin/env bash
set -euo pipefail
: "${PROJECT_ID:?export PROJECT_ID}"
cd "$(dirname "$0")/.."
for file in sql/01_train.sql sql/02_serving.sql sql/03_evaluate.sql; do
 bq --project_id="$PROJECT_ID" --location=US query --use_legacy_sql=false < "$file"
done
```
