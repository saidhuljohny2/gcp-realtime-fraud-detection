import argparse
import json
import math
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
from google.cloud import aiplatform, bigquery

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

RAW_FIELDS = [
    "transaction_id",
    "customer_id",
    "transaction_timestamp",
    "amount",
    "merchant_category",
    "transaction_type",
    "customer_city",
    "transaction_city",
    "device_type",
    "is_international",
    "distance_from_home_km",
]

HISTORY_QUERY_TEMPLATE = """
WITH history AS (
  SELECT transaction_id, amount, transaction_timestamp
  FROM `{base}.credit_card_transactions`
  WHERE customer_id = @cid AND transaction_timestamp < @ts
  UNION ALL
  SELECT transaction_id, amount, transaction_timestamp
  FROM `{base}.unique_predictions`
  WHERE customer_id = @cid AND transaction_timestamp < @ts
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
FROM `{base}.customers` AS customers
CROSS JOIN stats
WHERE customers.customer_id = @cid
"""


def extract_fraud_probability(pred: dict) -> float:
    """Extracts the probability score for label '1' from Vertex AI prediction formats."""
    if "predicted_is_fraud_probs" in pred:
        for item in pred["predicted_is_fraud_probs"]:
            if isinstance(item, dict) and str(item.get("label")) == "1":
                return float(item["prob"])

    label_score_pairs = [
        ("classes", "scores"),
        ("labels", "probabilities"),
        ("predicted_is_fraud_labels", "predicted_is_fraud_probs"),
        ("is_fraud_values", "is_fraud_probs"),
    ]
    for labels_key, scores_key in label_score_pairs:
        if labels_key in pred and scores_key in pred:
            for label, value in zip(pred[labels_key], pred[scores_key]):
                if str(label) == "1":
                    return float(value)

    raise ValueError(f"Unrecognized serving response: {pred}")


def determine_risk_level(is_fraud: bool, probability: float) -> str:
    if not is_fraud:
        return "LOW"
    if probability >= 0.9:
        return "CRITICAL"
    if probability >= 0.7:
        return "HIGH"
    return "MEDIUM"


def encode_json(row: dict) -> bytes:
    return json.dumps(row, default=str).encode("utf-8")


class ScoreTransactionFn(beam.DoFn):
    def __init__(self, project: str, region: str, endpoint_id: str, threshold: float):
        self.project = project
        self.region = region
        self.endpoint_id = endpoint_id
        self.threshold = threshold

    def setup(self):
        self.bq = bigquery.Client(project=self.project, location="US")
        endpoint_path = (
            f"projects/{self.project}/locations/{self.region}/endpoints/{self.endpoint_id}"
        )
        self.endpoint = aiplatform.Endpoint(endpoint_path)

    def process(self, message: bytes):
        stage = "parse"
        try:
            # 1. Parse and validate incoming Pub/Sub message
            raw = json.loads(message.decode("utf-8"))
            row = {key: raw[key] for key in RAW_FIELDS}

            ts = datetime.fromisoformat(
                row["transaction_timestamp"].replace("Z", "+00:00")
            )
            if ts.tzinfo is None:
                raise ValueError("Timestamp must include timezone")

            for field in ("amount", "distance_from_home_km"):
                row[field] = float(row[field])
                if not math.isfinite(row[field]) or row[field] < 0:
                    raise ValueError(f"Invalid numeric value for {field}")

            if row["amount"] <= 0 or row["is_international"] not in (0, 1):
                raise ValueError("Invalid transaction")

            # 2. Fetch historical customer metrics from BigQuery
            stage = "history"
            dataset_base = f"{self.project}.fraud_detection"
            query = HISTORY_QUERY_TEMPLATE.format(base=dataset_base)
            job_config = bigquery.QueryJobConfig(
                query_parameters=[
                    bigquery.ScalarQueryParameter("cid", "STRING", row["customer_id"]),
                    bigquery.ScalarQueryParameter("tid", "STRING", row["transaction_id"]),
                    bigquery.ScalarQueryParameter("ts", "TIMESTAMP", ts),
                ]
            )

            history_row = next(
                iter(self.bq.query(query, job_config=job_config).result(timeout=60)),
                None,
            )
            if history_row is None:
                raise ValueError("Unknown customer")

            # 3. Engineer features
            stage = "features"
            local_time = ts.astimezone(ZoneInfo("Asia/Kolkata"))
            avg_amount = float(history_row.avg_amount)

            row.update(
                transaction_hour=local_time.hour,
                day_of_week=local_time.strftime("%A"),
                is_weekend=int(local_time.weekday() >= 5),
                is_night_transaction=int(local_time.hour < 6),
                is_different_city=int(row["customer_city"] != row["transaction_city"]),
                customer_avg_amount=round(avg_amount, 2),
                amount_to_avg_ratio=round(row["amount"] / avg_amount, 2),
                transactions_last_24h=int(history_row.recent),
            )

            # 4. Run model inference on Vertex AI
            stage = "prediction"
            instance = {key: row[key] for key in FEATURES}
            response = self.endpoint.predict(instances=[instance])

            prob = extract_fraud_probability(response.predictions[0])
            if not 0 <= prob <= 1:
                raise ValueError("Invalid score")

            is_fraud = int(prob >= self.threshold)
            model_version = str(
                getattr(response, "model_version_id", None)
                or response.deployed_model_id
            )

            row.update(
                predicted_is_fraud=is_fraud,
                fraud_probability=prob,
                risk_level=determine_risk_level(bool(is_fraud), prob),
                prediction_timestamp=datetime.now(timezone.utc).isoformat(),
                model_version=model_version,
            )
            yield row

        except Exception as exc:
            yield beam.pvalue.TaggedOutput(
                "errors",
                {
                    "stage": stage,
                    "error": str(exc),
                    "message": message.decode("utf-8", errors="replace"),
                },
            )


def parse_args():
    parser = argparse.ArgumentParser(description="Streaming Fraud Detection Pipeline")
    parser.add_argument("--app_project", required=True)
    parser.add_argument("--endpoint_id", required=True)
    parser.add_argument("--app_region", default="us-central1")
    parser.add_argument("--threshold", type=float, default=0.5)
    return parser.parse_known_args()


def main():
    args, pipeline_args = parse_args()
    project = args.app_project
    project_prefix = f"projects/{project}"

    input_sub = f"{project_prefix}/subscriptions/credit-card-transactions-sub"
    bq_table = f"{project}:fraud_detection.transaction_predictions"
    alerts_topic = f"{project_prefix}/topics/fraud-alerts"
    errors_topic = f"{project_prefix}/topics/fraud-processing-errors"

    options = PipelineOptions(pipeline_args, streaming=True)

    with beam.Pipeline(options=options) as pipeline:
        # Read & score incoming transactions
        processed = (
            pipeline
            | "Read Transactions" >> beam.io.ReadFromPubSub(subscription=input_sub, id_label="transaction_id")
            | "Score Transactions" >> beam.ParDo(
                ScoreTransactionFn(
                    project=project,
                    region=args.app_region,
                    endpoint_id=args.endpoint_id,
                    threshold=args.threshold,
                )
            ).with_outputs("errors", main="valid")
        )

        # Write all valid predictions to BigQuery
        bq_writes = (
            processed.valid
            | "Write to BigQuery" >> beam.io.WriteToBigQuery(
                bq_table,
                create_disposition="CREATE_NEVER",
                write_disposition="WRITE_APPEND",
                method="STREAMING_INSERTS",
                insert_retry_strategy="RETRY_ON_TRANSIENT_ERROR",
            )
        )

        # Publish high-risk fraud alerts to Pub/Sub
        (
            processed.valid
            | "Filter Fraud Only" >> beam.Filter(lambda r: r["predicted_is_fraud"] == 1)
            | "Encode Alerts" >> beam.Map(encode_json)
            | "Publish Alerts" >> beam.io.WriteToPubSub(alerts_topic)
        )

        # Collect processing & BigQuery write errors into a single dead-letter topic
        bq_errors = (
            bq_writes.failed_rows_with_errors
            | "Format BQ Errors" >> beam.Map(lambda err: {"stage": "bigquery_write", "error": str(err)})
        )

        (
            (processed.errors, bq_errors)
            | "Merge Errors" >> beam.Flatten()
            | "Encode Errors" >> beam.Map(encode_json)
            | "Publish Errors" >> beam.io.WriteToPubSub(errors_topic)
        )


if __name__ == "__main__":
    main()