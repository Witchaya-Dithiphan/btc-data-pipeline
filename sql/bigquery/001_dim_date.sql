-- BigQuery, not Postgres: run these files by hand in the BigQuery console after
-- staging is loaded. scripts/migrate.py only reads sql/*.sql and skips them.
--
-- dim_date: a calendar, one row per day from the first candle to today. Days are UTC.
-- Not only days with candles: just after 00:00 a quality check or an order already has
-- the new date, while that day's first candle has not closed yet.
CREATE OR REPLACE VIEW mart.dim_date AS
SELECT
    date_key,
    EXTRACT(YEAR FROM date_key)                  AS year,
    EXTRACT(MONTH FROM date_key)                 AS month,
    FORMAT_DATE('%A', date_key)                  AS day_name,
    -- 1 = Sunday ... 7 = Saturday; sort by this, not by day_name
    EXTRACT(DAYOFWEEK FROM date_key)             AS day_of_week,
    EXTRACT(DAYOFWEEK FROM date_key) IN (1, 7)   AS is_weekend
FROM UNNEST(GENERATE_DATE_ARRAY(
    (SELECT DATE(MIN(open_time)) FROM staging.prices), CURRENT_DATE()
)) AS date_key;
