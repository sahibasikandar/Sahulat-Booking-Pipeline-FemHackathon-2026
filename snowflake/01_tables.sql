USE ROLE ACCOUNTADMIN;
USE WAREHOUSE SAHULAT_WH;
USE SCHEMA SAHULAT_DB.CORE;

-- 1) One row per file loaded (audit trail)
CREATE TABLE IF NOT EXISTS RAW_BOOKING_FILES (
  file_key          STRING        NOT NULL,
  bucket            STRING,
  source            STRING,
  record_count      NUMBER,
  contract_ts       TIMESTAMP_TZ,
  contract_status   STRING,
  sqs_message_id    STRING,
  loaded_at         TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
  PRIMARY KEY (file_key)
);

-- 2) Staging: file records as-is, tagged with a batch id
CREATE TABLE IF NOT EXISTS STG_BOOKINGS (
  batch_id          STRING        NOT NULL,
  source_file       STRING,
  booking_id        STRING,
  customer_id       STRING,
  provider_id       STRING,
  service_id        STRING,
  area              STRING,
  booked_at         TIMESTAMP_NTZ,
  scheduled_for     DATE,
  status            STRING,
  quoted_price_pkr  NUMBER(12,0),
  channel           STRING,
  payment_method    STRING,
  loaded_at         TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- 3) Final table: MERGE target on booking_id
CREATE TABLE IF NOT EXISTS BOOKINGS (
  booking_id        STRING        NOT NULL,
  customer_id       STRING,
  provider_id       STRING,
  service_id        STRING,
  area              STRING,
  booked_at         TIMESTAMP_NTZ,
  scheduled_for     DATE,
  status            STRING,
  quoted_price_pkr  NUMBER(12,0),
  channel           STRING,
  payment_method    STRING,
  source_file       STRING,
  first_loaded_at   TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
  last_updated_at   TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
  PRIMARY KEY (booking_id)
);
