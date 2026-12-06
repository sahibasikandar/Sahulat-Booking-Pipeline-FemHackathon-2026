import os
import json
import hashlib
from urllib.parse import unquote_plus

import boto3

s3 = boto3.client("s3")
sns = boto3.client("sns")
FIFO_TOPIC_ARN = os.environ["FIFO_TOPIC_ARN"]   # sahulat-events.fifo (set in env vars)


def lambda_handler(event, context):
    published = 0

    # Lambda is triggered by the standard SNS topic; each record wraps one S3 notification
    for sns_record in event["Records"]:
        s3_event = json.loads(sns_record["Sns"]["Message"])

        # "Records" is missing in the s3:TestEvent that S3 sends when a notification is created
        for rec in s3_event.get("Records", []):
            bucket = rec["s3"]["bucket"]["name"]
            key = unquote_plus(rec["s3"]["object"]["key"])   # S3 URL-encodes keys in events

            # The contract lives in the object's metadata; head_object reads it without downloading
            head = s3.head_object(Bucket=bucket, Key=key)
            meta = head.get("Metadata", {})
            source = meta.get("source", "unknown")          # "unknown" will not match any filter

            message = {
                "bucket": bucket,
                "key": key,
                "source": source,
                "record_count": int(meta.get("record-count", 0)),
                "timestamp": meta.get("timestamp"),
                "status": meta.get("status"),
            }

            # FIFO needs a dedup id: same file (same ETag) republished within 5 min is dropped
            dedup_id = hashlib.sha256(f"{bucket}/{key}/{head['ETag']}".encode()).hexdigest()

            sns.publish(
                TopicArn=FIFO_TOPIC_ARN,
                Message=json.dumps(message),
                MessageAttributes={                          # the filter policy matches on this
                    "source": {"DataType": "String", "StringValue": source}
                },
                MessageGroupId=source,                       # FIFO ordering is per group
                MessageDeduplicationId=dedup_id,
            )
            published += 1

    return {"published": published}
