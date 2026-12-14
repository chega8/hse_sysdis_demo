"""Count delivery outcomes and show one real order per outcome."""

import argparse
import csv
import gzip
from pathlib import Path
from collections import Counter
from datetime import datetime


def delivery_outcome(order):
    actual = order["order_delivered_customer_date"]
    promised = order["order_estimated_delivery_date"]
    if order["order_status"] != "delivered" or not actual or not promised:
        return "unknown"
    if datetime.fromisoformat(actual).date() > datetime.fromisoformat(promised).date():
        return "late"
    return "on_time"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("orders", type=Path, nargs="?",
                        default=Path(__file__).with_name("orders_sample.csv"),
                        help="Orders CSV or CSV.GZ (default: bundled sample)")
    args = parser.parse_args()
    counts = Counter()
    seen = set()
    examples = {}
    open_orders = gzip.open if args.orders.suffix == ".gz" else open
    with open_orders(args.orders, "rt", encoding="utf-8", newline="") as source:
        for order in csv.DictReader(source):
            identifier = order["order_id"]
            if not identifier or identifier in seen:
                raise ValueError(f"Missing or duplicate order_id: {identifier!r}")
            seen.add(identifier)
            outcome = delivery_outcome(order)
            counts[outcome] += 1
            if outcome not in examples:
                examples[outcome] = order
    print("order_id | status | promised | actual | outcome")
    for outcome, order in examples.items():
        print(" | ".join((order["order_id"], order["order_status"],
                          order["order_estimated_delivery_date"],
                          order["order_delivered_customer_date"] or "—", outcome)))
    print("Total:", len(seen), dict(counts))


if __name__ == "__main__":
    main()
