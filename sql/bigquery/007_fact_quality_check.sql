-- fact_quality_check: one row per check per pipeline run.
-- has_problem is true when the check found at least one bad row (n_rows > 0).
-- date_key and hour_key are when the check ran, not the candle's time.
CREATE OR REPLACE VIEW mart.fact_quality_check AS
SELECT
  id                           AS quality_check_id,
  checked_at,
  DATE(checked_at)                     AS date_key,
  EXTRACT(HOUR FROM checked_at)  AS hour_key,
  check_name,
  severity,
  n_rows,
  n_rows > 0                    AS has_problem
FROM staging.quality_checks;
