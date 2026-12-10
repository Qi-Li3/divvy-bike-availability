-- Split every interval at hour boundaries inside the target period and aggregate durations to
-- station x local hour. Splitting is done on UTC hours: America/Chicago offsets are whole hours,
-- so UTC hour boundaries are also local hour boundaries (also across DST changes).
-- Target period [{{period_start_utc}}, {{period_end_utc}}) UTC = Oct 1-30 2026 local.
-- Columns ending _s are seconds. Duration-weighted, never event-weighted.
CREATE OR REPLACE TABLE cb_station_hour AS
WITH iv AS (
    SELECT *,
           GREATEST(start_utc, TIMESTAMP '{{period_start_utc}}') AS cs,
           LEAST(end_raw_utc, TIMESTAMP '{{period_end_utc}}') AS ce_raw,
           LEAST(end_unc_utc, TIMESTAMP '{{period_end_utc}}') AS ce_unc,
           LEAST(end_24h_utc, TIMESTAMP '{{period_end_utc}}') AS ce_24h,
           LEAST(end_6h_utc, TIMESTAMP '{{period_end_utc}}') AS ce_6h,
           LEAST(end_1h_utc, TIMESTAMP '{{period_end_utc}}') AS ce_1h
    FROM cb_intervals
    WHERE LEAST(end_raw_utc, TIMESTAMP '{{period_end_utc}}') > GREATEST(start_utc, TIMESTAMP '{{period_start_utc}}')
), hours AS (
    SELECT iv.*,
           UNNEST(generate_series(date_trunc('hour', cs), ce_raw - INTERVAL 1 MICROSECOND, INTERVAL 1 HOUR)) AS hour_utc
    FROM iv
), pieces AS (
    SELECT nuid, hour_utc, eligible_state, bikes, slots,
           empty_flag, fixed_flag, rel10_flag, rel15_flag, rel20_flag,
           GREATEST(0, epoch(LEAST(hour_utc + INTERVAL 1 HOUR, ce_raw) - GREATEST(hour_utc, cs))) AS s_raw,
           GREATEST(0, epoch(LEAST(hour_utc + INTERVAL 1 HOUR, ce_unc) - GREATEST(hour_utc, cs))) AS s_unc,
           GREATEST(0, epoch(LEAST(hour_utc + INTERVAL 1 HOUR, ce_24h) - GREATEST(hour_utc, cs))) AS s_24h,
           GREATEST(0, epoch(LEAST(hour_utc + INTERVAL 1 HOUR, ce_6h) - GREATEST(hour_utc, cs))) AS s_6h,
           GREATEST(0, epoch(LEAST(hour_utc + INTERVAL 1 HOUR, ce_1h) - GREATEST(hour_utc, cs))) AS s_1h
    FROM hours
)
SELECT nuid,
       hour_utc,
       timezone('America/Chicago', hour_utc AT TIME ZONE 'UTC') AS local_hour_start,
       COUNT(*) AS pieces,
       SUM(s_raw) AS observed_raw_s,
       SUM(s_raw - s_unc) AS network_gap_excluded_s,
       -- primary policy (6 h cap)
       COALESCE(SUM(s_6h) FILTER (WHERE eligible_state), 0) AS valid_s_6h,
       COALESCE(SUM(s_6h) FILTER (WHERE NOT eligible_state), 0) AS invalid_s_6h,
       SUM(s_unc - s_6h) AS cf_excluded_s_6h,
       COALESCE(SUM(s_6h) FILTER (WHERE rel10_flag), 0) AS rel10_s_6h,
       COALESCE(SUM(s_6h) FILTER (WHERE rel15_flag), 0) AS rel15_s_6h,
       COALESCE(SUM(s_6h) FILTER (WHERE rel20_flag), 0) AS rel20_s_6h,
       COALESCE(SUM(s_6h) FILTER (WHERE fixed_flag), 0) AS fixed_s_6h,
       COALESCE(SUM(s_6h) FILTER (WHERE empty_flag), 0) AS empty_s_6h,
       COALESCE(SUM(s_6h * bikes) FILTER (WHERE eligible_state), 0) AS bike_s_6h,
       -- sensitivity policies
       COALESCE(SUM(s_1h) FILTER (WHERE eligible_state), 0) AS valid_s_1h,
       COALESCE(SUM(s_1h) FILTER (WHERE rel10_flag), 0) AS rel10_s_1h,
       COALESCE(SUM(s_1h) FILTER (WHERE fixed_flag), 0) AS fixed_s_1h,
       COALESCE(SUM(s_1h) FILTER (WHERE empty_flag), 0) AS empty_s_1h,
       COALESCE(SUM(s_24h) FILTER (WHERE eligible_state), 0) AS valid_s_24h,
       COALESCE(SUM(s_24h) FILTER (WHERE rel10_flag), 0) AS rel10_s_24h,
       COALESCE(SUM(s_24h) FILTER (WHERE fixed_flag), 0) AS fixed_s_24h,
       COALESCE(SUM(s_24h) FILTER (WHERE empty_flag), 0) AS empty_s_24h,
       COALESCE(SUM(s_unc) FILTER (WHERE eligible_state), 0) AS valid_s_unc,
       COALESCE(SUM(s_unc) FILTER (WHERE rel10_flag), 0) AS rel10_s_unc,
       COALESCE(SUM(s_unc) FILTER (WHERE fixed_flag), 0) AS fixed_s_unc,
       COALESCE(SUM(s_unc) FILTER (WHERE empty_flag), 0) AS empty_s_unc
FROM pieces
GROUP BY nuid, hour_utc;

-- Analysis universe: stations with any valid duration under the primary policy.
CREATE OR REPLACE TABLE cb_universe AS
SELECT nuid FROM cb_station_hour GROUP BY nuid HAVING COALESCE(SUM(valid_s_6h), 0) > 0;
