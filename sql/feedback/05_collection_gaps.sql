-- Every interval longer than 120 s between consecutive collected snapshots (extended data).
WITH snaps AS (
    SELECT DISTINCT snapshot_ts, local_ts, observation_window FROM status_extended
), ordered AS (
    SELECT snapshot_ts AS gap_end_utc,
           local_ts AS gap_end_local,
           observation_window AS window_after_gap,
           LAG(snapshot_ts) OVER (ORDER BY snapshot_ts) AS gap_start_utc,
           LAG(local_ts) OVER (ORDER BY snapshot_ts) AS gap_start_local,
           LAG(observation_window) OVER (ORDER BY snapshot_ts) AS window_before_gap
    FROM snaps
)
SELECT gap_start_utc, gap_end_utc, gap_start_local, gap_end_local,
       window_before_gap, window_after_gap,
       epoch(gap_end_utc - gap_start_utc) AS gap_seconds,
       epoch(gap_end_utc - gap_start_utc) / 3600.0 AS gap_hours,
       window_before_gap <> window_after_gap AS is_between_windows
FROM ordered
WHERE gap_start_utc IS NOT NULL
  AND epoch(gap_end_utc - gap_start_utc) > 120
ORDER BY gap_start_utc;
