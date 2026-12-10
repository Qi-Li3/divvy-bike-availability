-- Observed collection coverage of the extended dataset by Chicago local date and window.
-- Counts distinct collected snapshots (not hours of continuous monitoring).
WITH snaps AS (
    SELECT DISTINCT snapshot_ts, local_ts, observation_window, data_source
    FROM status_extended
), ordered AS (
    SELECT *,
           epoch(snapshot_ts - LAG(snapshot_ts) OVER (ORDER BY snapshot_ts)) AS gap_from_previous_s
    FROM snaps
)
SELECT CAST(local_ts AS DATE) AS local_date,
       strftime(CAST(local_ts AS DATE), '%A') AS local_weekday,
       observation_window,
       COUNT(*) AS snapshots,
       COUNT(*) FILTER (WHERE data_source = 'silver_committed') AS silver_committed_snapshots,
       COUNT(*) FILTER (WHERE data_source = 'bronze_local_supplement') AS local_supplement_snapshots,
       COUNT(DISTINCT date_trunc('minute', local_ts)) AS observed_minute_slots,
       COUNT(DISTINCT EXTRACT(hour FROM local_ts)) AS local_hours_touched,
       MIN(local_ts) AS first_local_ts,
       MAX(local_ts) AS last_local_ts,
       MAX(gap_from_previous_s) FILTER (WHERE gap_from_previous_s < 3600) AS max_within_window_gap_s,
       COUNT(*) FILTER (WHERE gap_from_previous_s > 120 AND gap_from_previous_s < 3600) AS within_window_gaps_over_120s
FROM ordered
GROUP BY 1, 2, 3
ORDER BY 1, 3;
