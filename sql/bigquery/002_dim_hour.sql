-- dim_hour: one row per hour of the day (UTC), with a market session label.
-- The session hours are our own simple split and ignore daylight saving.
CREATE OR REPLACE VIEW mart.dim_hour AS
WITH hours AS (
    SELECT DISTINCT EXTRACT(HOUR FROM open_time) AS hour_key
    FROM staging.prices
)
SELECT
    hour_key,
    MOD(hour_key + 7, 24) AS hour_thai,          -- Thailand is UTC+7
    CASE
        WHEN hour_key < 8 THEN 'Asia'
        WHEN hour_key < 13 THEN 'London'
        WHEN hour_key < 21 THEN 'New York'
        ELSE 'Other'
    END AS session
FROM hours;
