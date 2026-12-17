# import all modules
import json
from datetime import datetime, timezone
from zoneinfo import ZoneInfo
import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
from google.cloud import aiplatform, bigquery

# configuration
PROJECT_ID = 'gcp-fraud-detection-1000'
REGION = 'us-central1'
ENDPOINT_ID = '1116677753064652800'
DATASET = "fraud_detection"
BQ_TABLE = 'gcp-fraud-detection-1000.fraud_detection.transaction_predictions'
SUBSCRIPTION = 'projects/gcp-fraud-detection-1000/subscriptions/credit-card-transactions-sub'
FRAUD_TOPIC = 'projects/gcp-fraud-detection-1000/topics/fraud-alerts'

# 14 features expected by model
FEATURES = [
    "amount",
    "transaction_hour",
    "day_of_week",
    "is_weekend",
    "is_night_transaction",
    "merchant_category",
    "transaction_type",
    "device_type",
    "is_international",
    "distance_from_home_km",
    "is_different_city",
    "customer_avg_amount",
    "amount_to_avg_ratio",
    "transactions_last_24h",
]

# history sql query
HISTORY_QUERY = f"""
WITH history AS (
    SELECT
        transaction_id,
        amount,
        transaction_timestamp
    FROM `{PROJECT_ID}.{DATASET}.credit_card_transactions`
    WHERE customer_id = @cid
      AND transaction_timestamp < @ts

    UNION ALL

    SELECT
        transaction_id,
        amount,
        transaction_timestamp
    FROM `{PROJECT_ID}.{DATASET}.transaction_predictions`
    WHERE customer_id = @cid
      AND transaction_timestamp < @ts
),
dedup AS (
    SELECT *
    FROM history
    WHERE transaction_id != @tid
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY transaction_id
        ORDER BY transaction_timestamp
    ) = 1
),
stats AS (
    SELECT
        AVG(amount) AS avg_amount,
        COUNTIF(transaction_timestamp >= TIMESTAMP_SUB(@ts, INTERVAL 24 HOUR)) AS recent
    FROM dedup
)
SELECT
    COALESCE(stats.avg_amount, customers.average_transaction_amount) AS avg_amount,
    stats.recent
FROM `{PROJECT_ID}.{DATASET}.customers` AS customers
CROSS JOIN stats
WHERE customers.customer_id = @cid
"""
class GetCustomerHistory(beam.DoFn):
    def setup(self):
        self.client = bigquery.Client(project=PROJECT_ID, location="US")

    def process(self, row: dict):
        row = dict(row)
        ts = datetime.fromisoformat(row["transaction_timestamp"].replace("Z", "+00:00"))

        job_config = bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter("cid", "STRING", row["customer_id"]),
                bigquery.ScalarQueryParameter("ts", "TIMESTAMP", ts),
                bigquery.ScalarQueryParameter("tid", "STRING", row["transaction_id"]),
            ]
        )

        result = self.client.query(HISTORY_QUERY, job_config=job_config).result()
        history = next(iter(result), None)

        if history is None:
            raise ValueError("Customer not found")

        row["historical_avg_amount"] = float(history.avg_amount)
        row["transactions_last_24h"] = int(history.recent)

        yield row

# validate function
def validate_transaction(row: dict) -> bool:
    return bool(
        row.get("transaction_id")
        and row.get("customer_id")
        and row.get("transaction_timestamp")
        and row.get("amount", 0) > 0
        and row.get("transaction_type") in {"Online", "POS", "ATM"}
    )

# generate 5 basic features
def generate_basic_features(row: dict) -> dict:
    row = dict(row)
    ts = datetime.fromisoformat(row["transaction_timestamp"].replace("Z", "+00:00"))
    local_time = ts.astimezone(ZoneInfo("Asia/Kolkata"))

    row["transaction_hour"] = local_time.hour
    row["day_of_week"] = local_time.strftime("%A")
    row["is_weekend"] = int(local_time.weekday() >= 5)
    row["is_night_transaction"] = int(local_time.hour < 6)
    row["is_different_city"] = int(row["customer_city"] != row["transaction_city"])

    return row

def generate_historical_features(row: dict) -> dict:
    row = dict(row)
    avg_amount = row.pop("historical_avg_amount")

    if avg_amount <= 0:
        raise ValueError("Invalid historical average")

    row["customer_avg_amount"] = round(avg_amount, 2)
    row["amount_to_avg_ratio"] = round(row["amount"] / avg_amount, 2)

    return row

def extract_fraud_probability(prediction: dict) -> float:
    labels = prediction["is_fraud_values"]
    probabilities = prediction["is_fraud_probs"]

    for label, probability in zip(labels, probabilities):
        if str(label) in {"1", "1.0"}:
            probability = float(probability)
            if not 0 <= probability <= 1:
                raise ValueError("Invalid fraud score")
            return probability

    raise ValueError("Fraud class not found")

# connect to vertex ai end point
class PredictFraud(beam.DoFn):
    def setup(self):
        aiplatform.init(project=PROJECT_ID, location=REGION)
        self.endpoint = aiplatform.Endpoint(
            endpoint_name=(f"projects/{PROJECT_ID}/locations/{REGION}/endpoints/{ENDPOINT_ID}")
        )

    def process(self, row: dict):
        row = dict(row)
        instance = {key: row[key] for key in FEATURES}

        response = self.endpoint.predict(instances=[instance])
        prediction = response.predictions[0]

        row["fraud_probability"] = extract_fraud_probability(prediction)
        row["model_version"] = str(
            getattr(response, "model_version_id", None) or response.deployed_model_id
        )

        yield row

def classify_risk(row: dict) -> dict:
    row = dict(row)
    probability = row["fraud_probability"]
    row["predicted_is_fraud"] = int(probability >= 0.5)

    if probability >= 0.90:
        risk = "CRITICAL"
    elif probability >= 0.70:
        risk = "HIGH"
    elif probability >= 0.50:
        risk = "MEDIUM"
    else:
        risk = "LOW"

    row["risk_level"] = risk
    row["prediction_timestamp"] = datetime.now(timezone.utc).isoformat()

    return row

# encode to utf-8
def encode_json(row): 
    return json.dumps(row,default=str).encode()
    
# main function
def main():
    options = PipelineOptions(
        streaming = True,
        project = 'gcp-fraud-detection-1000',
        region = 'us-central1',
        runner = 'DataflowRunner',
        temp_location = 'gs://temp_df_12172026/temp/',
        staging_location = 'gs://temp_df_12172026/stg/',
        job_name = 'fraud-detection-streaming-pipeline'
    )

    # define beam pipeline
    with beam.Pipeline(options=options) as p:
        predictions = (
            p
            | "read from pubsub" >> beam.io.ReadFromPubSub(subscription=SUBSCRIPTION)
            | "Parse JSON" >> beam.Map(json.loads)
            | "Validate Transactions" >> beam.Filter(validate_transaction)
            | "Basic Features" >> beam.Map(generate_basic_features)
            | "Get Customer History" >> beam.ParDo(GetCustomerHistory())
            | "Historical Features" >> beam.Map(generate_historical_features)
            | "Predict Fraud" >> beam.ParDo(PredictFraud())
            | "Classify Risk" >> beam.Map(classify_risk)
        )

        # Write all predictions to BigQuery
        predictions | "Write BigQuery" >> beam.io.WriteToBigQuery(
            BQ_TABLE,
            create_disposition="CREATE_NEVER",
            write_disposition="WRITE_APPEND",
            method="STREAMING_INSERTS",
        )

        # Filter suspected fraud and publish alerts
        (
            predictions
            | "Filter Fraud" >> beam.Filter(lambda row: row["predicted_is_fraud"] == 1)
            | "Encode Alerts" >> beam.Map(encode_json)
            | "Publish Alerts" >> beam.io.WriteToPubSub(FRAUD_TOPIC)
        )
    
if __name__ == "__main__":
    main()    
