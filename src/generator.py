import argparse
import json
import random
import time
import uuid
from datetime import datetime, timezone

from google.cloud import bigquery, pubsub_v1

MERCHANT_CATEGORIES = [
    "Grocery",
    "Electronics",
    "Shopping",
    "Restaurant",
    "Fuel",
    "Travel",
    "Entertainment",
]

TRANSACTION_TYPES = ["Online", "POS", "ATM"]
ONLINE_DEVICES = ["Mobile", "Desktop", "Tablet"]


def parse_args():
    parser = argparse.ArgumentParser(
        description="Simulate and publish credit card transactions to Pub/Sub."
    )
    parser.add_argument("--project", required=True, help="GCP project ID")
    parser.add_argument(
        "--count", type=int, default=100, help="Number of transactions to generate"
    )
    parser.add_argument(
        "--interval",
        type=float,
        default=2.0,
        help="Delay in seconds between published messages",
    )
    return parser.parse_args()


def generate_transaction(customer) -> dict:
    """Generates a single synthetic normal or suspicious transaction for a customer."""
    is_suspicious = random.random() < 0.10

    if is_suspicious:
        txn_type = "Online"
        is_international = int(random.random() < 0.40)
        distance_km = round(random.uniform(100, 2000), 2)
        amount = round(random.uniform(10000, 100000), 2)
    else:
        txn_type = random.choice(TRANSACTION_TYPES)
        is_international = int(random.random() < 0.03)
        distance_km = round(random.uniform(0, 150), 2)
        max_normal_amount = 50 + (3 * customer.average_transaction_amount)
        amount = round(random.uniform(50, max_normal_amount), 2)

    if is_international:
        txn_city = "Dubai"
    elif distance_km < 50:
        txn_city = customer.customer_city
    else:
        txn_city = "Pune"

    device_map = {
        "POS": "POS Terminal",
        "ATM": "ATM Machine",
    }
    device_type = device_map.get(txn_type, random.choice(ONLINE_DEVICES))

    return {
        "transaction_id": f"TXN-{uuid.uuid4().hex}",
        "customer_id": customer.customer_id,
        "transaction_timestamp": datetime.now(timezone.utc).isoformat(),
        "amount": amount,
        "merchant_category": random.choice(MERCHANT_CATEGORIES),
        "transaction_type": txn_type,
        "customer_city": customer.customer_city,
        "transaction_city": txn_city,
        "device_type": device_type,
        "is_international": is_international,
        "distance_from_home_km": distance_km,
    }


def main():
    args = parse_args()

    bq_client = bigquery.Client(project=args.project, location="US")
    query = f"SELECT * FROM `{args.project}.fraud_detection.customers`"
    customers = list(bq_client.query(query).result())

    publisher = pubsub_v1.PublisherClient()
    topic_path = publisher.topic_path(args.project, "credit-card-transactions")

    for _ in range(args.count):
        customer = random.choice(customers)
        row = generate_transaction(customer)
        payload = json.dumps(row).encode("utf-8")

        future = publisher.publish(
            topic_path,
            payload,
            transaction_id=row["transaction_id"],
        )
        message_id = future.result(timeout=30)
        print(message_id, row)

        time.sleep(args.interval)


if __name__ == "__main__":
    main()