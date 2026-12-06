import os
import json
import uuid
from urllib.parse import unquote_plus

# The Snowflake connector wants a writable home directory; Lambda only allows /tmp
os.environ.setdefault("HOME", "/tmp")

import boto3
import snowflake.connector
from cryptography.hazmat.primitives import serialization

sqs = boto3.client("sqs")
s3 = boto3.client("s3")
secrets = boto3.client("secretsmanager")

QUEUE_URL = os.environ["QUEUE_URL"]
SECRET_ID = os.environ.get("SECRET_ID", "sahulat/snowflake")
MAX_MESSAGES = 10

_secret_cache = None  # reused across warm invocations


def get_secret():
    global _secret_cache
    if _secret_cache is None:
        resp = secrets.get_secret_value(SecretId=SECRET_ID)
        _secret_cache = json.loads(resp["SecretString"])
    return _secret_cache


def connect():
    """Key-pair auth: no password anywhere. The private key lives only in Secrets Manager."""
    sec = get_secret()
    key = serialization.load_pem_private_key(sec["private_key"].encode(), password=None)
    der = key.private_bytes(
        encoding=serialization.Encoding.DER,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )
    return snowflake.connector.connect(
        account=sec["account"],
        user=sec["user"],
        role=sec["role"],
        warehouse=sec["warehouse"],
        database=sec["database"],
        schema=sec["schema"],
        private_key=der,
        autocommit=False,          # one transaction per batch
        login_timeout=30,
    )


def read_message(msg):
    """SQS body is an SNS envelope; the router's JSON is inside its 'Message' string."""
    envelope = json.loads(msg["Body"])
    payload = json.loads(envelope["Message"])
    bucket = payload["bucket"]
    key = unquote_plus(payload["key"])
    obj = s3.get_object(Bucket=bucket, Key=key)
    doc = json.loads(obj["Body"].read())
    return {
        "msg": msg,
        "bucket": bucket,
        "key": key,
        "contract": doc["contract"],
        "records": doc["records"],
    }


def lambda_handler(event, context):
    resp = sqs.receive_message(
        QueueUrl=QUEUE_URL,
        MaxNumberOfMessages=MAX_MESSAGES,
        WaitTimeSeconds=5,
    )
    messages = resp.get("Messages", [])
    if not messages:
        print("queue empty")
        return {"messages": 0, "files": 0, "rows": 0}

    # 1) Read every file. A bad message is skipped (not deleted), so SQS retries it
    #    and after 3 receives moves it to the DLQ, without blocking the good ones.
    files, bad = {}, 0
    for msg in messages:
        try:
            item = read_message(msg)
            files.setdefault(item["key"], item)      # same file twice in a batch -> keep one
            item.setdefault("all_msgs", [])
        except Exception as exc:
            bad += 1
            print(f"skipping message {msg['MessageId']}: {exc!r}")
            continue
        files[item["key"]]["all_msgs"].append(msg)

    if not files:
        raise RuntimeError("no readable messages in this batch")

    batch_id = str(uuid.uuid4())
    conn = connect()
    try:
        cur = conn.cursor()

        # 2) RAW_BOOKING_FILES: one row per file (MERGE so a replay never duplicates)
        for f in files.values():
            c = f["contract"]
            cur.execute(
                """
                MERGE INTO RAW_BOOKING_FILES t
                USING (SELECT %s AS file_key, %s AS bucket, %s AS source, %s AS record_count,
                              TO_TIMESTAMP_TZ(%s) AS contract_ts, %s AS contract_status,
                              %s AS sqs_message_id) s
                ON t.file_key = s.file_key
                WHEN MATCHED THEN UPDATE SET loaded_at = CURRENT_TIMESTAMP(),
                                             sqs_message_id = s.sqs_message_id
                WHEN NOT MATCHED THEN INSERT
                  (file_key, bucket, source, record_count, contract_ts, contract_status, sqs_message_id)
                  VALUES (s.file_key, s.bucket, s.source, s.record_count, s.contract_ts,
                          s.contract_status, s.sqs_message_id)
                """,
                (f["key"], f["bucket"], c.get("source"), c.get("record_count"),
                 c.get("timestamp"), c.get("status"), f["msg"]["MessageId"]),
            )

        # 3) STG_BOOKINGS: all records of this batch, tagged with batch_id
        rows = []
        for f in files.values():
            for r in f["records"]:
                rows.append((
                    batch_id, f["key"], r["booking_id"], r.get("customer_id"),
                    r.get("provider_id"), r.get("service_id"), r.get("area"),
                    r.get("booked_at"), r.get("scheduled_for"), r.get("status"),
                    r.get("quoted_price_pkr"), r.get("channel"), r.get("payment_method"),
                ))
        cur.executemany(
            """
            INSERT INTO STG_BOOKINGS
              (batch_id, source_file, booking_id, customer_id, provider_id, service_id, area,
               booked_at, scheduled_for, status, quoted_price_pkr, channel, payment_method)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            rows,
        )

        # 4) MERGE into BOOKINGS on booking_id (idempotent)
        cur.execute(
            """
            MERGE INTO BOOKINGS t
            USING (
              SELECT * FROM STG_BOOKINGS
              WHERE batch_id = %(batch_id)s
              QUALIFY ROW_NUMBER() OVER (PARTITION BY booking_id ORDER BY loaded_at DESC) = 1
            ) s
            ON t.booking_id = s.booking_id
            WHEN MATCHED THEN UPDATE SET
              customer_id = s.customer_id, provider_id = s.provider_id, service_id = s.service_id,
              area = s.area, booked_at = s.booked_at, scheduled_for = s.scheduled_for,
              status = s.status, quoted_price_pkr = s.quoted_price_pkr, channel = s.channel,
              payment_method = s.payment_method, source_file = s.source_file,
              last_updated_at = CURRENT_TIMESTAMP()
            WHEN NOT MATCHED THEN INSERT
              (booking_id, customer_id, provider_id, service_id, area, booked_at, scheduled_for,
               status, quoted_price_pkr, channel, payment_method, source_file)
            VALUES
              (s.booking_id, s.customer_id, s.provider_id, s.service_id, s.area, s.booked_at,
               s.scheduled_for, s.status, s.quoted_price_pkr, s.channel, s.payment_method,
               s.source_file)
            """,
            {"batch_id": batch_id},
        )
        conn.commit()
    except Exception:
        conn.rollback()
        raise            # messages are NOT deleted; SQS redelivers, then DLQ after 3 receives
    finally:
        conn.close()

    # 5) Delete messages only now, after the MERGE has committed
    to_delete = []
    for f in files.values():
        for m in f["all_msgs"]:
            to_delete.append({"Id": str(len(to_delete)), "ReceiptHandle": m["ReceiptHandle"]})
    for i in range(0, len(to_delete), 10):
        sqs.delete_message_batch(QueueUrl=QUEUE_URL, Entries=to_delete[i:i + 10])

    result = {
        "batch_id": batch_id,
        "messages": len(messages),
        "files": len(files),
        "rows": len(rows),
        "skipped_bad": bad,
    }
    print(json.dumps(result))
    return result
