-- Window-level comparison (primary rule: bikes <= 10% of capacity; fixed rule shown for reference).
-- Rows 1-2: full observation windows (very different length and time-of-day coverage).
-- Rows 3-4: matched-time comparison restricted to common minute slots (query 06).
WITH tagged AS (
    SELECT 'full_window' AS comparison, e.*
    FROM status_extended e
    UNION ALL
    SELECT 'matched_time_common_slots', e.*
    FROM status_extended e
    JOIN fb_matched_time_snapshots m
      ON m.snapshot_ts = e.snapshot_ts AND m.observation_window = e.observation_window
    WHERE m.is_common_slot
), station AS (
    SELECT comparison, observation_window, station_id, COUNT(*) AS n
    FROM tagged WHERE eligible_obs GROUP BY 1, 2, 3
)
SELECT t.comparison,
       t.observation_window,
       COUNT(DISTINCT t.snapshot_ts) AS snapshots,
       MIN(t.local_ts) AS first_local_ts,
       MAX(t.local_ts) AS last_local_ts,
       epoch(MAX(t.snapshot_ts) - MIN(t.snapshot_ts)) / 3600.0 AS span_hours,
       COUNT(DISTINCT CAST(t.local_ts AS DATE)) AS local_dates_touched,
       COUNT(DISTINCT EXTRACT(hour FROM t.local_ts)) AS local_hours_of_day_covered,
       COUNT(DISTINCT t.station_id) FILTER (WHERE t.eligible_obs) AS stations_with_eligible_obs,
       (SELECT COUNT(*) FROM station s WHERE s.comparison = t.comparison
          AND s.observation_window = t.observation_window AND s.n >= 10) AS stations_with_10plus_obs,
       COUNT(*) FILTER (WHERE t.eligible_obs) AS valid_obs,
       COUNT(*) FILTER (WHERE t.rel10_flag) AS rel10_shortage_obs,
       COUNT(*) FILTER (WHERE t.rel10_flag) * 1.0 / COUNT(*) FILTER (WHERE t.eligible_obs) AS rel10_shortage_rate,
       COUNT(*) FILTER (WHERE t.empty_flag) AS empty_obs,
       COUNT(*) FILTER (WHERE t.empty_flag) * 1.0 / COUNT(*) FILTER (WHERE t.eligible_obs) AS empty_rate,
       COUNT(*) FILTER (WHERE t.fixed_flag) AS fixed_shortage_obs,
       COUNT(*) FILTER (WHERE t.fixed_flag) * 1.0 / COUNT(*) FILTER (WHERE t.eligible_obs) AS fixed_shortage_rate
FROM tagged t
GROUP BY 1, 2
ORDER BY 1 DESC, 2;
