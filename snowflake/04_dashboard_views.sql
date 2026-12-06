-- =====================================================================
-- Sahulat Real-Time Bookings Platform | Snowflake setup (4 of 4)
-- Reporting views for the Power BI dashboard
-- Base view: SAHULAT_DB.CORE.VW_BOOKINGS (see 02_vw_bookings_and_bi_role.sql)
-- Run as: ACCOUNTADMIN. Run each CREATE statement separately.
-- Revenue = quoted_price_pkr of COMPLETED bookings only (quoted, not paid).
-- "Lost" bookings = CANCELLED + NO-SHOW.
-- =====================================================================

USE ROLE ACCOUNTADMIN;
USE WAREHOUSE SAHULAT_WH;
USE SCHEMA SAHULAT_DB.CORE;

-- 1. KPI summary (one row) -> cards
CREATE OR REPLACE VIEW VW_KPI_SUMMARY AS
SELECT
    COUNT(*)                                                    AS total_bookings,
    COUNT_IF(status = 'COMPLETED')                              AS completed_bookings,
    COUNT_IF(status = 'CANCELLED')                              AS cancelled_bookings,
    COUNT_IF(status = 'NO-SHOW')                                AS no_show_bookings,
    SUM(IFF(status = 'COMPLETED', quoted_price_pkr, 0))         AS revenue_pkr,
    ROUND(DIV0(SUM(IFF(status = 'COMPLETED', quoted_price_pkr, 0)),
               COUNT_IF(status = 'COMPLETED')), 0)              AS avg_completed_value_pkr,
    ROUND(100 * DIV0(COUNT_IF(status = 'CANCELLED'), COUNT(*)), 1)                       AS cancellation_rate_pct,
    ROUND(100 * DIV0(COUNT_IF(status IN ('CANCELLED','NO-SHOW')), COUNT(*)), 1)          AS lost_booking_rate_pct,
    COUNT(DISTINCT customer_id)                                 AS unique_customers,
    COUNT(DISTINCT provider_id)                                 AS unique_providers
FROM VW_BOOKINGS;

-- 2. Demand, cancellations and revenue by area
CREATE OR REPLACE VIEW VW_AREA_PERFORMANCE AS
SELECT
    area,
    COUNT(*)                                                    AS total_bookings,
    COUNT_IF(status = 'COMPLETED')                              AS completed_bookings,
    COUNT_IF(status = 'CANCELLED')                              AS cancelled_bookings,
    COUNT_IF(status = 'NO-SHOW')                                AS no_show_bookings,
    ROUND(100 * DIV0(COUNT_IF(status = 'CANCELLED'), COUNT(*)), 1)                AS cancellation_rate_pct,
    ROUND(100 * DIV0(COUNT_IF(status IN ('CANCELLED','NO-SHOW')), COUNT(*)), 1)   AS lost_booking_rate_pct,
    SUM(IFF(status = 'COMPLETED', quoted_price_pkr, 0))         AS revenue_pkr
FROM VW_BOOKINGS
GROUP BY area;

-- 3. Status breakdown
CREATE OR REPLACE VIEW VW_STATUS_BREAKDOWN AS
SELECT
    status,
    COUNT(*)                                                    AS bookings,
    ROUND(100 * RATIO_TO_REPORT(COUNT(*)) OVER (), 1)           AS share_pct,
    SUM(quoted_price_pkr)                                       AS quoted_value_pkr
FROM VW_BOOKINGS
GROUP BY status;

-- 4. Revenue by payment method
CREATE OR REPLACE VIEW VW_REVENUE_BY_PAYMENT_METHOD AS
SELECT
    payment_method,
    COUNT(*)                                                    AS total_bookings,
    COUNT_IF(status = 'COMPLETED')                              AS completed_bookings,
    SUM(IFF(status = 'COMPLETED', quoted_price_pkr, 0))         AS revenue_pkr,
    ROUND(100 * RATIO_TO_REPORT(SUM(IFF(status = 'COMPLETED', quoted_price_pkr, 0))) OVER (), 1) AS revenue_share_pct
FROM VW_BOOKINGS
GROUP BY payment_method;

-- 5. Booking channel mix
CREATE OR REPLACE VIEW VW_CHANNEL_PERFORMANCE AS
SELECT
    channel,
    COUNT(*)                                                    AS total_bookings,
    ROUND(100 * RATIO_TO_REPORT(COUNT(*)) OVER (), 1)           AS share_pct,
    ROUND(100 * DIV0(COUNT_IF(status IN ('CANCELLED','NO-SHOW')), COUNT(*)), 1) AS lost_booking_rate_pct,
    SUM(IFF(status = 'COMPLETED', quoted_price_pkr, 0))         AS revenue_pkr
FROM VW_BOOKINGS
GROUP BY channel;

-- 6. Service performance (service_id only; no service name column in BOOKINGS)
CREATE OR REPLACE VIEW VW_SERVICE_PERFORMANCE AS
SELECT
    service_id,
    COUNT(*)                                                    AS total_bookings,
    ROUND(AVG(quoted_price_pkr), 0)                             AS avg_quoted_price_pkr,
    ROUND(100 * DIV0(COUNT_IF(status IN ('CANCELLED','NO-SHOW')), COUNT(*)), 1) AS lost_booking_rate_pct,
    SUM(IFF(status = 'COMPLETED', quoted_price_pkr, 0))         AS revenue_pkr
FROM VW_BOOKINGS
GROUP BY service_id;

-- 7. Provider performance (which providers have the most no-shows/cancellations)
CREATE OR REPLACE VIEW VW_PROVIDER_PERFORMANCE AS
SELECT
    provider_id,
    COUNT(*)                                                    AS total_bookings,
    COUNT_IF(status = 'COMPLETED')                              AS completed_bookings,
    COUNT_IF(status IN ('CANCELLED','NO-SHOW'))                 AS lost_bookings,
    ROUND(100 * DIV0(COUNT_IF(status = 'COMPLETED'), COUNT(*)), 1) AS completion_rate_pct,
    SUM(IFF(status = 'COMPLETED', quoted_price_pkr, 0))         AS revenue_pkr
FROM VW_BOOKINGS
GROUP BY provider_id;

-- 8. Scheduled workload by day (when providers are needed)
CREATE OR REPLACE VIEW VW_DAILY_SCHEDULE AS
SELECT
    scheduled_for,
    COUNT(*)                                                    AS scheduled_bookings,
    SUM(quoted_price_pkr)                                       AS quoted_value_pkr
FROM VW_BOOKINGS
GROUP BY scheduled_for;

-- 9. Bookings created per hour (reflects generator run time, not real demand)
CREATE OR REPLACE VIEW VW_HOURLY_BOOKINGS AS
SELECT
    booking_hour,
    COUNT(*)                                                    AS bookings
FROM VW_BOOKINGS
GROUP BY booking_hour;

-- 10. Area x status matrix (heatmap / matrix visual)
CREATE OR REPLACE VIEW VW_AREA_STATUS_MATRIX AS
SELECT
    area,
    status,
    COUNT(*)                                                    AS bookings
FROM VW_BOOKINGS
GROUP BY area, status;

-- 11. Pipeline health (data lineage). ASSUMES RAW_BOOKING_FILES has columns
--     record_count and loaded_at. Check with: DESC TABLE RAW_BOOKING_FILES;
CREATE OR REPLACE VIEW VW_PIPELINE_HEALTH AS
SELECT
    COUNT(*)                                                    AS files_loaded,
    SUM(record_count)                                           AS records_received,
    MIN(loaded_at)                                              AS first_load,
    MAX(loaded_at)                                              AS last_load
FROM RAW_BOOKING_FILES;

-- 12. Optional: allow the read-only BI role to read the new views
-- (only if SAHULAT_BI_ROLE was created)
-- GRANT SELECT ON ALL VIEWS IN SCHEMA SAHULAT_DB.CORE TO ROLE SAHULAT_BI_ROLE;

-- 13. Smoke test (screenshot: 39d_snowflake_dashboard_views.png)
SHOW VIEWS IN SCHEMA SAHULAT_DB.CORE;
SELECT * FROM VW_KPI_SUMMARY;
SELECT * FROM VW_AREA_PERFORMANCE ORDER BY total_bookings DESC;
