-- Full-window station ranking per observation window (descriptive; windows not time-matched).
-- >= 10 eligible observations per station-window; original tie-break order.
WITH station AS (
    SELECT observation_window, station_id,
           arg_max(station_name, snapshot_ts) AS station_name,
           MAX(capacity) AS capacity,
           COUNT(*) AS valid_obs,
           COUNT(*) FILTER (WHERE rel10_flag) AS rel10_shortage_obs,
           COUNT(*) FILTER (WHERE empty_flag) AS empty_obs,
           COUNT(*) FILTER (WHERE fixed_flag) AS fixed_shortage_obs,
           AVG(bikes_available) AS avg_bikes_available
    FROM status_extended
    WHERE eligible_obs
    GROUP BY 1, 2
    HAVING COUNT(*) >= 10
), snaps AS (
    SELECT observation_window, COUNT(DISTINCT snapshot_ts) AS window_snapshots
    FROM status_extended GROUP BY 1
)
SELECT s.*, w.window_snapshots,
       s.valid_obs * 1.0 / w.window_snapshots AS observation_coverage,
       s.rel10_shortage_obs * 1.0 / s.valid_obs AS rel10_shortage_rate,
       s.empty_obs * 1.0 / s.valid_obs AS empty_rate,
       s.fixed_shortage_obs * 1.0 / s.valid_obs AS fixed_shortage_rate,
       ROW_NUMBER() OVER (PARTITION BY s.observation_window
                          ORDER BY s.rel10_shortage_obs * 1.0 / s.valid_obs DESC,
                                   s.empty_obs * 1.0 / s.valid_obs DESC,
                                   s.avg_bikes_available ASC, s.capacity DESC NULLS LAST,
                                   s.station_id ASC) AS rel10_rank
FROM station s JOIN snaps w USING (observation_window)
ORDER BY s.observation_window, rel10_rank;
