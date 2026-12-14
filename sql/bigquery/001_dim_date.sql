-- BigQuery, not Postgres: run these files by hand in the BigQuery console after
-- staging is loaded. scripts/migrate.py only reads sql/*.sql and skips them.
--
-- dim_date: one row per day that has at least one candle. Days are UTC.
CREATE OR REPLACE VIEW mart.dim_date AS
SELECT DISTINCT
    DATE(open_time)                              AS date_key,
    EXTRACT(YEAR FROM DATE(open_time))           AS year,
    EXTRACT(MONTH FROM DATE(open_time))          AS month,
    FORMAT_DATE('%A', DATE(open_time))           AS day_name,
    -- 1 = Sunday ... 7 = Saturday; sort by this, not by day_name
    EXTRACT(DAYOFWEEK FROM DATE(open_time))      AS day_of_week,
    EXTRACT(DAYOFWEEK FROM DATE(open_time)) IN (1, 7) AS is_weekend
FROM staging.prices;
