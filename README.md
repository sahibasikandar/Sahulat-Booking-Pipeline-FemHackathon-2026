# Sahulat Real-Time Bookings Platform

**FemHack 2026 · Saylani IT · Track MCDE-F (Multi-Cloud Data Engineering, Final level, Batch 5)**
**Team:** Sahiba Sikandar and Wajeeha Badar · Built on 6 December 2026

Sahulat is a proposed Pakistani super app where households book, pay for and track everyday services. This project is its real-time data backbone: a generator Lambda writes synthetic booking events to S3 every minute, the events are routed through SNS and SQS FIFO, a loader Lambda merges them into Snowflake, and Power BI visualises the result.

> All data is synthetic and generated from the Sahulat Data Pack. No external API keys are used and no credentials are stored in this repository.

---

## Contents

1. [Architecture](#1-architecture)
2. [Repository structure](#2-repository-structure)
3. [AWS and Snowflake resources](#3-aws-and-snowflake-resources)
4. [Task 1: Ingest](#4-task-1-ingest)
5. [Task 2: Route](#5-task-2-route)
6. [Task 3: Load into Snowflake](#6-task-3-load-into-snowflake)
7. [Task 4: Power BI](#7-task-4-power-bi)
8. [Security and cost controls](#8-security-and-cost-controls)
9. [Verification and evidence](#9-verification-and-evidence)
10. [How to deploy](#10-how-to-deploy)
11. [Known issues and honest notes](#11-known-issues-and-honest-notes)
12. [Stretch goals](#12-stretch-goals)
13. [AI tools declaration](#13-ai-tools-declaration)
14. [Teardown](#14-teardown)

---

## 1. Architecture

![Architecture diagram](architecture.png)

Editable source: [`architecture.svg`](architecture.svg)

```mermaid
flowchart LR
    EB1[EventBridge<br/>rate 1 min] --> ING[lambda_bookings_ingest]
    ING --> S3[(S3<br/>raw/bookings/...json)]
    S3 -->|ObjectCreated| SNS1[SNS standard<br/>sahulat-raw-topic]
    SNS1 --> RTR[sahulat_lambda_router]
    RTR -->|source attribute| SNS2[SNS FIFO<br/>sahulat-events.fifo]
    SNS2 -->|filter: source=bookings| Q[SQS FIFO<br/>sahulat-bookings-queue.fifo]
    Q -.->|failed receives| DLQ[sahulat-bookings-dlq.fifo]
    EB2[EventBridge schedule] --> LDR[lambda_bookings_to_snowflake]
    Q --> LDR
    SM[Secrets Manager<br/>key-pair] -.-> LDR
    LDR --> SF[(Snowflake<br/>SAHULAT_DB.CORE)]
    SF --> PBI[Power BI<br/>VW_BOOKINGS]
```

**Data flow**

1. EventBridge fires `lambda_bookings_ingest` every minute.
2. The Lambda writes 20-50 synthetic booking events to `s3://femhack-sahulat-cde-837728/raw/bookings/YYYY/MM/DD/HHMM.json`, with the contract stored in the file and as S3 object metadata.
3. The S3 ObjectCreated event publishes to the standard SNS topic `sahulat-raw-topic`.
4. `sahulat_lambda_router` republishes to the FIFO topic `sahulat-events.fifo` with a `source` message attribute.
5. A filter policy delivers only `source = bookings` to `sahulat-bookings-queue.fifo`.
6. On a schedule, `lambda_bookings_to_snowflake` polls up to 10 messages, reads the files from S3, writes `RAW_BOOKING_FILES` and `STG_BOOKINGS`, then MERGEs into `BOOKINGS` on `booking_id`. Messages are deleted only after the MERGE commits.
7. Power BI reads the reporting views from Snowflake.

---

## 2. Repository structure

```
.
├── README.md
├── architecture.png / architecture.svg
├── lambda/
│   ├── ingest/        lambda_function.py + Data Pack CSVs (providers, services, customers)
│   ├── router/        lambda_function.py
│   └── loader/        lambda_function.py + requirements.txt (Lambda layer)
├── snowflake/
│   ├── 00_warehouse_and_resource_monitor.sql
│   ├── 01_tables.sql
│   ├── 02_vw_bookings_and_bi_role.sql      (base view VW_BOOKINGS and read-only BI role)
│   ├── 03_loader_user_and_grants.sql       (loader role, user, key-pair, grants)
│   ├── 04_dashboard_views.sql
│   └── merge.sql                           (reference copy of the loader's MERGEs)
├── powerbi/           sahulat.pbix
└── docs/screenshots/  evidence for each running component
```

---

## 3. AWS and Snowflake resources

| Layer | Resource | Notes |
|---|---|---|
| Region | `eu-north-1` (Stockholm) | |
| S3 | `femhack-sahulat-cde-837728` | Block all public access: On |
| EventBridge | ingest rule, `rate(1 minute)` | `[EDIT: rule name]` |
| EventBridge | loader schedule | `[EDIT: rule name and rate]` |
| Lambda | `lambda_bookings_ingest` | Env var `BUCKET`; bundles the Data Pack CSVs |
| Lambda | `sahulat_lambda_router` | Trigger: SNS `sahulat-raw-topic`; env var `FIFO_TOPIC_ARN` |
| Lambda | `sahulat_lambda_bookings_to_snowflake` | Env vars `QUEUE_URL`, `SECRET_ID`; reserved concurrency 1; dependencies from a layer |
| Lambda settings | runtime, memory, timeout | `[EDIT: runtime, memory and timeout of each Lambda]` |
| SNS | `sahulat-raw-topic` (standard) | Receives S3 events |
| SNS | `sahulat-events.fifo` (FIFO) | Receives router output |
| SQS | `sahulat-bookings-queue.fifo` | Main queue, SSE-SQS encryption |
| SQS | `sahulat-bookings-dlq.fifo` | Dead-letter queue, SSE-SQS encryption |
| Secrets Manager | `sahulat/snowflake` | JSON with Snowflake connection details and private key |
| Snowflake | database `SAHULAT_DB`, schema `CORE` | |
| Snowflake | warehouse `SAHULAT_WH` | X-Small, 60 s auto-suspend, auto-resume |
| Snowflake | resource monitor `SAHULAT_RM` | 5 credits per month, notify at 80%, suspend at 100% |
| Snowflake | user `SAHULAT_LOADER`, role `SAHULAT_LOADER_ROLE` | Key-pair auth |
| Power BI | `powerbi/sahulat.pbix` | Snowflake connector |

---

## 4. Task 1: Ingest

- **Trigger:** EventBridge, every minute.
- **Output:** 20-50 synthetic booking events per file.
- **S3 layout:** `raw/bookings/YYYY/MM/DD/HHMM.json` (time in Karachi, UTC+5).
- **Code:** [`lambda/ingest/lambda_function.py`](lambda/ingest/lambda_function.py)

### How events are generated
- The Lambda loads `providers.csv`, `services.csv` and `customers.csv` from the Data Pack at cold start.
- For each booking it picks a provider, takes the service from that provider, picks an area the provider serves, and draws a price inside that service's price range.
- `booking_id` is `BK` + `yymmddHHMM` + a two-digit counter, so it is unique per minute.
- Weights: status 50 Completed / 13 Pending / 12 In Progress / 13 Cancelled / 12 No-show; channel 50 App / 25 Web / 25 AI Assistant; payment method uniform over six methods.

### Contract
Each file carries the same contract in two places: S3 object metadata and the JSON body (`{"contract": {...}, "records": [...]}`).

| Field | S3 metadata key | Example |
|---|---|---|
| timestamp | `x-amz-meta-timestamp` | `2026-12-06T11:34:00+05:00` |
| source | `x-amz-meta-source` | `bookings` |
| record count | `x-amz-meta-record-count` | `28` |
| status | `x-amz-meta-status` | `ok` |

---

## 5. Task 2: Route

- **S3 event notification** `sahulat-raw-object-created`: all object create events, prefix `raw/bookings/`, suffix `.json`, destination `sahulat-raw-topic`.
- **Router** ([`lambda/router/lambda_function.py`](lambda/router/lambda_function.py)) reads the contract from the object's metadata with `head_object` (no download), so the source comes from the file itself. A missing source becomes `unknown`, which matches no filter. S3 test events (no `Records`) are ignored.
- **FIFO requirements:** `MessageGroupId` is the source (`bookings`). `MessageDeduplicationId` is a SHA-256 of bucket, key and ETag, so the same file republished within SNS's 5-minute dedup window is dropped.

### Subscription filter policy

```json
{
  "source": ["bookings"]
}
```

A message as it lands in the queue (trimmed):

```json
{
  "Type": "Notification",
  "TopicArn": "arn:aws:sns:eu-north-1:<account-id>:sahulat-events.fifo",
  "Message": "{\"bucket\": \"femhack-sahulat-cde-837728\", \"key\": \"raw/bookings/2026/12/06/1151.json\", \"source\": \"bookings\", \"record_count\": 32, \"timestamp\": \"2026-12-06T11:51:00+05:00\", \"status\": \"ok\"}",
  "MessageAttributes": { "source": { "Type": "String", "Value": "bookings" } }
}
```

---

## 6. Task 3: Load into Snowflake

**Code:** [`lambda/loader/lambda_function.py`](lambda/loader/lambda_function.py) · **SQL:** [`snowflake/`](snowflake/)

### Tables ([`01_tables.sql`](snowflake/01_tables.sql))

| Table | Purpose |
|---|---|
| `RAW_BOOKING_FILES` | One audit row per file (key, bucket, contract fields, SQS message id, load time) |
| `STG_BOOKINGS` | Records of each batch as-is, tagged with a `batch_id`. Kept after loading as an audit trail |
| `BOOKINGS` | Final table, one row per `booking_id`, MERGE target |

### What one loader run does
1. Receive up to 10 messages from the FIFO queue (long polling, 5 s).
2. Read each message: unwrap the SNS envelope, then read the file from S3. A message that cannot be read is skipped and not deleted.
3. Connect to Snowflake with key-pair auth (private key from Secrets Manager).
4. In **one transaction**: MERGE one row per file into `RAW_BOOKING_FILES`, insert all records into `STG_BOOKINGS` with a new `batch_id`, then MERGE that batch into `BOOKINGS` on `booking_id` ([`merge.sql`](snowflake/merge.sql)).
5. Commit. Only then delete the processed messages from SQS.

### Reliability and idempotency
- **Idempotent MERGE:** replaying a file updates existing rows by `booking_id` instead of inserting duplicates. Snowflake `PRIMARY KEY` constraints are not enforced, so idempotency comes from the MERGE, not from the constraint. Verified with:
  ```sql
  SELECT booking_id, COUNT(*) AS n
  FROM SAHULAT_DB.CORE.BOOKINGS
  GROUP BY booking_id
  HAVING COUNT(*) > 1;   -- returns no rows
  ```
- **Delete only after success:** on any error the transaction is rolled back and nothing is deleted, so SQS redelivers the messages.
- **DLQ:** `sahulat-bookings-dlq.fifo` receives messages that keep failing (`maxReceiveCount = 3` `[EDIT: confirm in the queue redrive policy]`).
- **Reserved concurrency = 1:** two loader runs never MERGE at the same time.
- **Same file twice in a batch:** kept once, and both messages are deleted.
- **Cost:** one connection and one transaction per batch of up to 10 files, on an X-Small warehouse that suspends after 60 seconds.

---

## 7. Task 4: Power BI

![Power BI dashboard](docs/screenshots/power_bi_dashboard.png)

- **Source:** Snowflake connector, base reporting view `VW_BOOKINGS` (defined in `02_vw_bookings_and_bi_role.sql`) `[EDIT: add any aggregate views the .pbix imports]`.
- **Model:** a date table related to the booking date, plus the measures below.
- **File:** [`powerbi/sahulat.pbix`](powerbi/sahulat.pbix)

### Definitions
- **Revenue PKR** = quoted price of COMPLETED bookings only (quoted, not paid).
- **Lost Booking %** = (CANCELLED + NO-SHOW) / total bookings.
- **Completion Rate %** = COMPLETED / total bookings, per channel.

`[EDIT: paste the DAX of your measures here]`

### Reporting views ([`04_dashboard_views.sql`](snowflake/04_dashboard_views.sql))

| View | Purpose |
|---|---|
| `VW_KPI_SUMMARY` | One row: totals, revenue, cancellation and lost-booking rates, unique customers and providers |
| `VW_AREA_PERFORMANCE` | Demand, cancellations and revenue by area |
| `VW_STATUS_BREAKDOWN` | Bookings and share by status |
| `VW_REVENUE_BY_PAYMENT_METHOD` | Revenue and share by payment method |
| `VW_CHANNEL_PERFORMANCE` | Bookings, share and lost rate by channel |
| `VW_SERVICE_PERFORMANCE` | Volume, average price, lost rate and revenue by service |
| `VW_PROVIDER_PERFORMANCE` | Completion and lost bookings per provider |
| `VW_DAILY_SCHEDULE` | Scheduled workload by day |
| `VW_HOURLY_BOOKINGS` | Bookings per hour (reflects generator run time, not real demand) |
| `VW_AREA_STATUS_MATRIX` | Area by status matrix |
| `VW_PIPELINE_HEALTH` | Files loaded, records received, first and last load |

### Business questions and visuals

| # | Business question | Visual |
|---|---|---|
| 1 | Which area has the highest demand? | Bar chart: Total Bookings by AREA |
| 2 | Which payment method generates the most revenue (PKR)? | Donut: Revenue PKR by PAYMENT_METHOD |
| 3 | Which channel performs better? | Bar chart: Completion Rate % by CHANNEL |
| 4 | How much demand is lost to cancellations and no-shows? | KPI card: Lost Booking %, with a STATUS slicer |

KPI cards: Total Bookings (about 6K), Revenue PKR (13.66M), Lost Booking % (24.4%), Unique Customers (1,192).

### Key insights
- North Nazimabad has the highest demand (about 650 bookings), followed by DHA and Gulistan-e-Johar (about 570 each).
- Revenue of PKR 13.66M is spread fairly evenly across the six payment methods (about 15% to 18% each), so no single method dominates.
- About 24% of bookings are cancelled or no-show. This is lost revenue and could be reduced with reminders and confirmations.
- All three channels (App, AI Assistant, Web) complete about half of their bookings, so no channel is clearly stronger.

> These patterns come from synthetic data. The generator draws status, channel and payment method independently with fixed weights (see Task 1), so the even payment split, the roughly 25% lost bookings and the equal channel completion rates reflect those weights. The pipeline and dashboard are what is being demonstrated, not real Sahulat behaviour.

---

## 8. Security and cost controls

| Control | Implementation |
|---|---|
| No credentials in code | Snowflake connection details and private key live in Secrets Manager (`sahulat/snowflake`) |
| Snowflake auth | Key-pair auth for `SAHULAT_LOADER`, no password |
| Least privilege (Snowflake) | `SAHULAT_LOADER_ROLE` has only SELECT/INSERT/UPDATE/DELETE on the three tables; a read-only BI role (`SAHULAT_BI_ROLE`) is defined for reporting `[EDIT: confirm which role Power BI connects with]` |
| Least privilege (AWS) | `[EDIT: describe the IAM role of each Lambda, e.g. router needs s3:GetObject for head_object and sns:Publish]` |
| Public access | S3 Block all public access is On |
| Encryption | SQS queues use SSE-SQS |
| Warehouse cost | `SAHULAT_WH` is X-Small, 60-second auto-suspend, created suspended |
| Spend cap | `SAHULAT_RM`: 5 credits per month, notify at 80%, suspend at 100% |
| Batch loads | One connection per batch of up to 10 files |
| Concurrency | Loader reserved concurrency = 1 |
| Repo hygiene | `.gitignore` excludes keys and `.env` files |

---

## 9. Verification and evidence

| Check | Result | Screenshot |
|---|---|---|
| S3 bucket is private | Block all public access: On | `01_s3_bucket_permissions.png` |
| Files appear every minute | `raw/bookings/2026/12/06/` keeps growing | `02_s3_raw_files_layout.png` |
| Contract in metadata | timestamp, source, record-count, status | `03_s3_object_metadata.png` |
| S3 to SNS notification | prefix `raw/bookings/`, suffix `.json` | `04_s3_event_notification.png` |
| Router trigger | SNS `sahulat-raw-topic` | `lamda_router.png` |
| FIFO message with `source` attribute | body and attribute visible | `message_detail.png` |
| Queue fills while loader is off | 10 messages, one per file | `poll_message.png` |
| Queue drained after load | queue and DLQ at 0 | `sqs_queue_drained.png` |
| Loader user with key pair | `SAHULAT_LOADER` with RSA public key | `snowflake_loader_user.png` |
| Warehouse | X-Small, suspended | `snowflake_wh.png` |
| Resource monitor | 5-credit monthly quota | `snowflake_resource_monitor.png`, `snowflake_resource_monitor2.png` |
| No duplicates | duplicate query returns no rows | `snowfllake_no_duplicate.png` |
| Dashboard | Power BI report | `power_bi_dashboard.png` |
| Loader configuration | reserved concurrency = 1 | `[EDIT: add screenshot]` |
| Successful load log | CloudWatch log of one batch | `[EDIT: add screenshot]` |

All screenshots are in [`docs/screenshots/`](docs/screenshots/).

---

## 10. How to deploy

1. **AWS basics:** create the S3 bucket `femhack-sahulat-<roll-no>` (block public access on) and the IAM roles for the three Lambdas.
2. **Snowflake:** as ACCOUNTADMIN run `snowflake/00` to `04` in order. Attach the loader's public key to `SAHULAT_LOADER`.
3. **Secret:** create the Secrets Manager secret `sahulat/snowflake` with the keys `account`, `user`, `role`, `warehouse`, `database`, `schema` and `private_key`.
4. **Queues and topics:** create the DLQ and the FIFO queue (with a redrive policy to the DLQ), the standard topic `sahulat-raw-topic`, and the FIFO topic `sahulat-events.fifo`. Subscribe the queue to the FIFO topic with the filter policy above.
5. **Router:** deploy `lambda/router`, set `FIFO_TOPIC_ARN`, subscribe it to `sahulat-raw-topic`, then add the S3 event notification (prefix `raw/bookings/`, suffix `.json`).
6. **Ingest:** zip `lambda/ingest` (including the CSVs), set `BUCKET`, add the EventBridge rule `rate(1 minute)`.
7. **Loader:** deploy `lambda/loader` with a layer containing `snowflake-connector-python` and `cryptography`, set `QUEUE_URL` and `SECRET_ID`, set reserved concurrency to 1, and add the EventBridge schedule **last**. Until then the queue simply holds one message per file.
8. **Power BI:** open `sahulat.pbix`, point the Snowflake connector at your account and refresh.

---

## 11. Known issues and honest notes

- `STG_BOOKINGS` is append-only (one batch per load), so it grows over time. It is useful as an audit trail but would need a retention rule in production.
- All bookings messages share one message group (`bookings`), so ordering is strict but one stuck message can hold back later ones: while an unreadable message is in flight, the rest of the group waits until its visibility timeout ends or it moves to the DLQ.
- Every booking is generated once with a random status, so the MERGE update path only runs when a file is replayed. Real status changes over time (Pending to Completed) are not simulated.
- Revenue is the quoted price of completed bookings, not a payment record, and the payment method is part of the generated booking.
- `VW_HOURLY_BOOKINGS` reflects when the generator ran, not real demand patterns.
- The queues have content-based deduplication disabled, so deduplication relies on the deduplication id set by the router.
- The AWS console screenshots were taken while signed in as the account root user. In production this should be an IAM user or role with MFA.
- `[EDIT: anything else that does not fully work yet]`

---

## 12. Stretch goals

- [ ] Second source (payments) through the same FIFO routing
- [ ] Data quality checks logged to `QUALITY_LOG`
- [ ] Infrastructure as code (SAM / CloudFormation / Terraform)
- [ ] CloudWatch alarm on DLQ depth

`[EDIT: tick whatever you finished]` The reporting views, pipeline-health view and resource monitor go beyond the core tasks.

---

## 13. AI tools declaration

AI coding assistants were used during this project: `[EDIT: e.g. Claude (Anthropic) for README and diagram drafting and code review]`. Both of us can explain every line of code in this repository.

---

## 14. Teardown

- [ ] Disable the ingest EventBridge rule after judging
- [ ] Disable the loader EventBridge schedule
- [ ] Suspend `SAHULAT_WH`
- [ ] Optionally delete S3 objects, queues and topics to stop all charges

---

*Prepared by Sahiba Sikandar and Wajeeha Badar for FemHack 2026 × Sahulat, task paper MCDE-F.*
