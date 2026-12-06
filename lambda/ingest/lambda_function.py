import os
import csv
import json
import random
from datetime import datetime, timedelta, timezone

import boto3

# ---- Setup (runs once per cold start) -------------------------------------
s3 = boto3.client("s3")
BUCKET = os.environ["BUCKET"]               # set in Lambda environment variables
PKT = timezone(timedelta(hours=5))          # Karachi time (UTC+5)
HERE = os.path.dirname(__file__)            # folder where the zip is unpacked


def load_csv(name):
    """Read a Data Pack CSV bundled inside the Lambda zip into a list of dicts."""
    with open(os.path.join(HERE, name), newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


PROVIDERS = load_csv("providers.csv")
SERVICES = {r["service_id"]: r for r in load_csv("services.csv")}
CUSTOMER_IDS = [r["customer_id"] for r in load_csv("customers.csv")]

# Value lists and weights follow the distributions seen in the Data Pack
STATUSES = ["Completed", "Pending", "In Progress", "Cancelled", "No-show"]
STATUS_WEIGHTS = [50, 13, 12, 13, 12]
CHANNELS = ["App", "Web", "AI Assistant"]
CHANNEL_WEIGHTS = [50, 25, 25]
PAYMENT_METHODS = ["Easypaisa", "Card", "JazzCash", "Cash on Service", "Raast", "Sahulat Wallet"]


def make_booking(now, n):
    """Build one realistic booking event."""
    provider = random.choice(PROVIDERS)                       # pick a provider first
    service = SERVICES[provider["service_id"]]                # service comes from the provider
    area = random.choice(provider["areas_served"].split(";")) # area must be one the provider serves
    price = random.randrange(
        int(service["min_price_pkr"]), int(service["max_price_pkr"]) + 1, 10
    )                                                         # price inside the service range
    return {
        "booking_id": f"BK{now:%y%m%d%H%M}{n:02d}",           # unique per minute + counter
        "customer_id": random.choice(CUSTOMER_IDS),
        "provider_id": provider["provider_id"],
        "service_id": provider["service_id"],
        "area": area,
        "booked_at": now.strftime("%Y-%m-%d %H:%M:%S"),
        "scheduled_for": (now + timedelta(days=random.randint(0, 3))).strftime("%Y-%m-%d"),
        "status": random.choices(STATUSES, STATUS_WEIGHTS)[0],
        "quoted_price_pkr": price,
        "channel": random.choices(CHANNELS, CHANNEL_WEIGHTS)[0],
        "payment_method": random.choice(PAYMENT_METHODS),
    }


def lambda_handler(event, context):
    now = datetime.now(PKT).replace(second=0, microsecond=0)  # round to the minute (HHMM in key)
    count = random.randint(20, 50)                            # 20-50 events per file
    records = [make_booking(now, i) for i in range(1, count + 1)]

    # The contract: also stored in the file and as S3 object metadata
    contract = {
        "timestamp": now.isoformat(),
        "source": "bookings",
        "record_count": len(records),
        "status": "ok",
    }

    key = f"raw/bookings/{now:%Y/%m/%d/%H%M}.json"
    s3.put_object(
        Bucket=BUCKET,
        Key=key,
        Body=json.dumps({"contract": contract, "records": records}).encode("utf-8"),
        ContentType="application/json",
        Metadata={                                            # becomes x-amz-meta-* headers
            "timestamp": contract["timestamp"],
            "source": contract["source"],
            "record-count": str(contract["record_count"]),
            "status": contract["status"],
        },
    )
    return {"key": key, "record_count": len(records)}
