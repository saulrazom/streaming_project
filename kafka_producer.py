"""
E-Commerce Kafka Producer
=========================
Procesamiento de Datos Masivos | ITESO

Streams synthetic e-commerce order events to a Kafka topic.
Generates the same order schema as the batch pipeline (data_producer.py)
so that both parts of the project share an identical data contract.

Each message is a JSON-encoded order enriched with an `event_timestamp`
field set to the actual wall-clock time of emission; the PySpark consumer
uses this field to anchor watermarks and window aggregations.

Usage:
  python3 kafka_producer.py --broker localhost:9092 --topic ecommerce-orders --rate 2

Dependencies:
  pip install kafka-python
"""

import argparse
import json
import random
import string
import time
from datetime import datetime, timedelta

from kafka import KafkaProducer

# ─────────────────────────────────────────────
# Constants
# ─────────────────────────────────────────────
CATEGORIES = [
    "Electronics", "Clothing", "Home & Garden", "Sports", "Books",
    "Beauty", "Toys", "Food & Beverage", "Automotive", "Health",
]

PAYMENT_METHODS = ["credit_card", "debit_card", "paypal", "oxxo", "bank_transfer"]
ORDER_STATUSES  = ["completed", "pending", "cancelled", "refunded", "shipped"]

REGIONS = [
    "CDMX", "Jalisco", "Nuevo Leon", "Puebla", "Yucatan",
    "Veracruz", "Guanajuato", "Chihuahua", "Sonora", "Oaxaca",
]

DEVICE_TYPES     = ["mobile", "desktop", "tablet"]
REFERRAL_SOURCES = ["organic", "paid_ad", "email", "social", "direct"]

N_CUSTOMERS = 500_000
N_PRODUCTS  = 100_000

DEFAULT_BROKER = "localhost:9092"
DEFAULT_TOPIC  = "ecommerce-orders"
DEFAULT_RATE   = 2   # messages per second


# ─────────────────────────────────────────────
# Order event generator
# ─────────────────────────────────────────────
def _rand_date(start_year: int = 2020, end_year: int = 2024) -> str:
    start = datetime(start_year, 1, 1)
    end   = datetime(end_year, 12, 31)
    return (start + timedelta(days=random.randint(0, (end - start).days))).strftime("%Y-%m-%d")


def _coupon_code() -> str:
    chars = string.ascii_uppercase + string.digits
    return "".join(random.choices(chars, k=8)) if random.random() < 0.3 else ""


def order_event(order_id: int) -> dict:
    """Return a single order dict enriched with the current wall-clock timestamp."""
    qty        = random.randint(1, 10)
    unit_price = round(random.uniform(5.0, 5_000.0), 2)
    discount   = round(random.uniform(0.0, 0.4), 2)
    order_date = _rand_date()

    return {
        "order_id":        order_id,
        "customer_id":     random.randint(1, N_CUSTOMERS),
        "product_id":      random.randint(1, N_PRODUCTS),
        "order_date":      order_date,
        "year":            order_date[:4],
        "month":           order_date[5:7],
        "category":        random.choice(CATEGORIES),
        "region":          random.choice(REGIONS),
        "quantity":        qty,
        "unit_price":      unit_price,
        "discount":        discount,
        "total_amount":    round(qty * unit_price * (1 - discount), 2),
        "payment_method":  random.choice(PAYMENT_METHODS),
        "status":          random.choice(ORDER_STATUSES),
        "shipping_days":   random.randint(1, 30),
        "is_returned":     random.choice([True, False]),
        "warehouse_id":    random.randint(1, 20),
        "coupon_code":     _coupon_code(),
        "device_type":     random.choice(DEVICE_TYPES),
        "referral_source": random.choice(REFERRAL_SOURCES),
        "event_timestamp": datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%S"),
    }


# ─────────────────────────────────────────────
# Producer
# ─────────────────────────────────────────────
def run_producer(args):
    producer = KafkaProducer(
        bootstrap_servers=args.broker,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    print(f"\n{'='*57}")
    print(f"  E-Commerce Kafka Producer")
    print(f"  Procesamiento de Datos Masivos | ITESO")
    print(f"{'='*57}")
    print(f"Connected to broker : {args.broker}")
    print(f"Topic               : {args.topic}")
    print(f"Rate                : {args.rate} msg/s")
    print(f"Records to send     : {'unlimited' if args.records == 0 else args.records}")
    print("-" * 57)

    delay    = 1.0 / args.rate
    order_id = 1
    count    = 0

    try:
        while args.records == 0 or count < args.records:
            event = order_event(order_id)

            producer.send(args.topic, value=event)
            producer.flush()

            order_id += 1
            count    += 1

            print(
                f"[{count:>6}] order_id={event['order_id']:>8}  "
                f"region={event['region']:<12}  "
                f"category={event['category']:<20}  "
                f"total=${event['total_amount']:>10.2f}  "
                f"ts={event['event_timestamp']}"
            )

            if args.records != 0 and count >= args.records:
                break

            time.sleep(delay)

    except KeyboardInterrupt:
        print("\nStopped by user.")
    finally:
        producer.close()
        print(f"\nDone. Total records sent: {count}")


# ─────────────────────────────────────────────
# CLI
# ─────────────────────────────────────────────
def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Stream synthetic e-commerce orders to a Kafka topic."
    )
    parser.add_argument(
        "--broker",
        default=DEFAULT_BROKER,
        help=f"Kafka bootstrap server (default: {DEFAULT_BROKER}).",
    )
    parser.add_argument(
        "--topic",
        default=DEFAULT_TOPIC,
        help=f"Kafka topic name (default: {DEFAULT_TOPIC}).",
    )
    parser.add_argument(
        "--rate",
        type=float,
        default=DEFAULT_RATE,
        help=f"Messages per second (default: {DEFAULT_RATE}).",
    )
    parser.add_argument(
        "--records",
        type=int,
        default=0,
        help="Number of records to send. 0 = run indefinitely until Ctrl+C (default: 0).",
    )
    return parser


def main():
    parser = build_parser()
    args = parser.parse_args()
    run_producer(args)


if __name__ == "__main__":
    main()
