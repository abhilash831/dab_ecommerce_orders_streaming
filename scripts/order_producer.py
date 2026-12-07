# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///

import json
import uuid
import random
import time

from datetime import datetime, timezone

input_path = (
    "/Volumes/ecommerce_streaming_test/streaming_lab/"
    "orders_volume/orders_inbox"
)

statuses = [
    "PLACED",
    "SHIPPED",
    "DELIVERED",
    "CANCELLED"
]

print("Starting continuous order producer...")

while True:

    order = {
        "event_id": str(uuid.uuid4()),
        "order_id": str(uuid.uuid4()),
        "customer_id": random.randint(1001, 1100),
        "amount": round(random.uniform(100, 10000), 2),
        "status": random.choice(statuses),
        "event_timestamp": datetime.now(
            timezone.utc
        ).isoformat()
    }

    file_name = f"order_{uuid.uuid4()}.json"

    dbutils.fs.put(
        f"{input_path}/{file_name}",
        json.dumps(order),
        False
    )

    print(f"Produced: {order}")

    time.sleep(5)
