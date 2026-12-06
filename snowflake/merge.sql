-- Reference copy of the two MERGE statements the loader Lambda runs
-- (lambda/loader/lambda_function.py). The Lambda passes the values as bind parameters;
-- here they are shown as placeholders. Both run inside one transaction per batch.

-- A) One audit row per file. Replaying a file updates the row instead of adding a new one.
MERGE INTO RAW_BOOKING_FILES t
USING (SELECT :file_key AS file_key, :bucket AS bucket, :source AS source,
              :record_count AS record_count, TO_TIMESTAMP_TZ(:contract_ts) AS contract_ts,
              :contract_status AS contract_status, :sqs_message_id AS sqs_message_id) s
ON t.file_key = s.file_key
WHEN MATCHED THEN UPDATE SET loaded_at = CURRENT_TIMESTAMP(),
                             sqs_message_id = s.sqs_message_id
WHEN NOT MATCHED THEN INSERT
  (file_key, bucket, source, record_count, contract_ts, contract_status, sqs_message_id)
  VALUES (s.file_key, s.bucket, s.source, s.record_count, s.contract_ts,
          s.contract_status, s.sqs_message_id);

-- B) Staging rows of this batch into the final table, idempotent on booking_id.
MERGE INTO BOOKINGS t
USING (
  SELECT * FROM STG_BOOKINGS
  WHERE batch_id = :batch_id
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
   s.source_file);
