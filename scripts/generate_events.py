import argparse
import json
import os
import random
import sys
import time
import uuid
from datetime import datetime

import requests
from dotenv import load_dotenv

load_dotenv()

BOOTSTRAP_SERVERS = os.getenv("KAFKA_INSTANCE_URL")
TOPIC_NAME = "dev_raw_events"
CA_CERT_PATH = os.path.join(os.path.dirname(__file__), "../kafka_certs/ca.pem")

SF_INSTANCE_URL = "https://orgfarm-b05c24fbc0-dev-ed.develop.my.salesforce.com"
SF_CLIENT_ID = "3MVG94bpcMC_ekBiZy6TUnreB20JbSGWiIWgLOr5.imVTePR_6bJOjHtepjefgQK5Zjt2KXliFxJdivbOxSCz"
SF_CLIENT_SECRET = os.getenv("SF_CLIENT_SECRET")


def fetch_salesforce_contact_ids():
    if not SF_CLIENT_SECRET:
        print(
            "Warning: SF_CLIENT_SECRET is not set. Skipping Salesforce contact IDs retrieval.",
            file=sys.stderr,
        )
        return []

    try:
        token_url = f"{SF_INSTANCE_URL}/services/oauth2/token"
        payload = {
            "grant_type": "client_credentials",
            "client_id": SF_CLIENT_ID,
            "client_secret": SF_CLIENT_SECRET,
        }
        resp = requests.post(token_url, data=payload)
        resp.raise_for_status()
        token_data = resp.json()
        access_token = token_data.get("access_token")
        instance_url = token_data.get("instance_url", SF_INSTANCE_URL)

        query = "SELECT Id FROM Contact WHERE IsDeleted = false"
        query_url = f"{instance_url}/services/data/v58.0/query?q={query}"
        headers = {"Authorization": f"Bearer {access_token}"}

        contact_ids = []
        while query_url:
            q_resp = requests.get(query_url, headers=headers)
            q_resp.raise_for_status()
            q_data = q_resp.json()
            for record in q_data.get("records", []):
                contact_ids.append(record["Id"])

            next_records_url = q_data.get("nextRecordsUrl")
            if next_records_url:
                query_url = f"{instance_url}{next_records_url}"
            else:
                query_url = None

        print(f"Fetched {len(contact_ids)} contact IDs from Salesforce.")
        return contact_ids
    except Exception as e:
        print(f"Error fetching Salesforce contact IDs: {e}", file=sys.stderr)
        return []


def parse_args():
    parser = argparse.ArgumentParser(
        description="Generate events and send them to Kafka using confluent-kafka."
    )
    parser.add_argument(
        "--max-customer-id",
        type=int,
        default=5,
        help="Maximum customer ID for the range 1..max_customer_id (default: 5)",
    )
    parser.add_argument(
        "--topic-name",
        type=str,
        default=TOPIC_NAME,
        help="Topic name (default: dev_raw_events)",
    )
    return parser.parse_args()


def delivery_report(err, msg):
    if err is not None:
        print(
            f"[{datetime.now().strftime('%H:%M:%S')}] Message delivery failed: {err}",
            file=sys.stderr,
        )
    else:
        print(
            f"[{datetime.now().strftime('%H:%M:%S')}] Send event: delivered to {msg.topic()} "
            f"[partition {msg.partition()}] at offset {msg.offset()}"
        )


def main():
    args = parse_args()

    sasl_username = os.getenv("KAFKA_USER")
    if not sasl_username:
        print("Error: Environment variable KAFKA_USER is not set!", file=sys.stderr)
        sys.exit(1)

    sasl_password = os.getenv("KAFKA_PASSWORD")
    if not sasl_password:
        print("Error: Environment variable KAFKA_PASSWORD is not set!", file=sys.stderr)
        sys.exit(1)

    if not BOOTSTRAP_SERVERS:
        print(
            "Error: Environment variable KAFKA_INSTANCE_URL is not set!",
            file=sys.stderr,
        )
        sys.exit(1)
    from confluent_kafka import Producer

    conf = {
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "SCRAM-SHA-256",
        "sasl.username": sasl_username,
        "sasl.password": sasl_password,
        "ssl.ca.location": CA_CERT_PATH,
    }

    print("Connecting to Aiven Kafka with confluent-kafka...")
    customer_ids = [str(i) for i in range(1, args.max_customer_id + 1)]
    sf_ids = fetch_salesforce_contact_ids()
    if sf_ids:
        customer_ids.extend(sf_ids)

    producer = Producer(conf)
    print(
        f"Producer successfully started. Begin generate events (max_customer_id={args.max_customer_id})..."
    )

    try:
        while True:
            currency = random.choices(
                ["USD", "BYN", "EUR"], weights=[0.475, 0.475, 0.05], k=1
            )[0]
            event = {
                "event_id": str(uuid.uuid4()),
                "customer_id": random.choice(customer_ids),
                "amount": round(random.uniform(10.0, 50.0), 2),
                "currency": currency,
                "date": datetime.now().strftime("%Y-%m-%d"),
            }

            producer.produce(
                args.topic_name,
                key=event["event_id"].encode("utf-8"),
                value=json.dumps(event).encode("utf-8"),
                callback=delivery_report,
            )
            producer.poll(0)

            sleep_time = random.randint(10, 20)
            time.sleep(sleep_time)

    except KeyboardInterrupt:
        print("\nGeneration was stopped by user.")
    finally:
        print("Flushing remaining messages...")
        producer.flush()
        print("Producer closed.")


if __name__ == "__main__":
    main()
