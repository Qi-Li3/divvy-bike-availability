-- Hourly shortage by Chicago local hour, fixed (<= 2) vs relative (<= 10% of capacity),
-- for the original Silver data and the extended data (all, Window A, Window B).
-- Coverage columns make the limited sampling explicit for every hour.
WITH base AS (
    SELECT 'original_silver' AS dataset, local_ts, snapshot_ts, fixed_flag, rel10_flag
    FROM status_original WHERE eligible_obs
    UNION ALL
    SELECT 'extended_all', local_ts, snapshot_ts, fixed_flag, rel10_flag
    FROM status_extended WHERE eligible_obs
    UNION ALL
    SELECT 'extended_window_' || observation_window, local_ts, snapshot_ts, fixed_flag, rel10_flag
    FROM status_extended WHERE eligible_obs
), long AS (
    SELECT dataset, 'fixed_le_2' AS rule, local_ts, snapshot_ts, fixed_flag AS flag FROM base
    UNION ALL
    SELECT dataset, 'relative_10pct', local_ts, snapshot_ts, rel10_flag FROM base
)
SELECT dataset, rule,
       EXTRACT(hour FROM local_ts)::INTEGER AS local_hour,
       COUNT(*) AS valid_obs,
       COUNT(*) FILTER (WHERE flag) AS shortage_obs,
       COUNT(*) FILTER (WHERE flag) * 1.0 / COUNT(*) AS shortage_rate,
       COUNT(DISTINCT CAST(local_ts AS DATE)) AS observed_local_dates,
       COUNT(DISTINCT date_trunc('minute', local_ts)) AS unique_sampled_minutes,
       COUNT(DISTINCT snapshot_ts) AS snapshots,
       string_agg(DISTINCT CAST(CAST(local_ts AS DATE) AS VARCHAR), ';' ORDER BY CAST(CAST(local_ts AS DATE) AS VARCHAR)) AS local_dates
FROM long
GROUP BY 1, 2, 3
ORDER BY 1, 2, 3;
