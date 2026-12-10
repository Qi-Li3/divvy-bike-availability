-- Station ranking on the EXTENDED data (Windows A + B pooled), primary rule bikes <= 10% of
-- capacity, used for the geographic map. Parameter $min_coverage = minimum share of snapshots
-- with an eligible observation required IN EACH WINDOW (A and B separately) for map/ranking
-- eligibility, so poorly observed stations, or stations seen in only one window, are not
-- prioritized. Window A dominates the pooled rate (it has ~10x more snapshots than Window B);
-- per-window counts and rates are reported.
WITH totals AS (
    SELECT COUNT(DISTINCT snapshot_ts) AS total_snapshots,
           COUNT(DISTINCT snapshot_ts) FILTER (WHERE observation_window = 'A') AS snapshots_a,
           COUNT(DISTINCT snapshot_ts) FILTER (WHERE observation_window = 'B') AS snapshots_b
    FROM status_extended
), station AS (
    SELECT station_id,
           arg_max(station_name, snapshot_ts) AS station_name,
           arg_max(latitude, snapshot_ts) AS latitude,
           arg_max(longitude, snapshot_ts) AS longitude,
           arg_max(capacity, snapshot_ts) AS capacity,
           MIN(capacity) AS min_capacity,
           MAX(capacity) AS max_capacity,
           COUNT(*) AS valid_obs,
           COUNT(*) FILTER (WHERE observation_window = 'A') AS valid_obs_a,
           COUNT(*) FILTER (WHERE observation_window = 'B') AS valid_obs_b,
           COUNT(*) FILTER (WHERE rel10_flag) AS rel10_shortage_obs,
           COUNT(*) FILTER (WHERE rel10_flag AND observation_window = 'A') AS rel10_shortage_obs_a,
           COUNT(*) FILTER (WHERE rel10_flag AND observation_window = 'B') AS rel10_shortage_obs_b,
           COUNT(*) FILTER (WHERE empty_flag) AS empty_obs,
           COUNT(*) FILTER (WHERE fixed_flag) AS fixed_shortage_obs,
           AVG(bikes_available) AS avg_bikes_available
    FROM status_extended
    WHERE eligible_obs
    GROUP BY station_id
), rated AS (
    SELECT s.*, t.total_snapshots, t.snapshots_a, t.snapshots_b,
           s.valid_obs * 1.0 / t.total_snapshots AS observation_coverage,
           s.valid_obs_a * 1.0 / t.snapshots_a AS observation_coverage_a,
           s.valid_obs_b * 1.0 / t.snapshots_b AS observation_coverage_b,
           s.rel10_shortage_obs * 1.0 / s.valid_obs AS rel10_shortage_rate,
           s.rel10_shortage_obs_a * 1.0 / NULLIF(s.valid_obs_a, 0) AS rel10_shortage_rate_a,
           s.rel10_shortage_obs_b * 1.0 / NULLIF(s.valid_obs_b, 0) AS rel10_shortage_rate_b,
           s.empty_obs * 1.0 / s.valid_obs AS empty_rate,
           s.fixed_shortage_obs * 1.0 / s.valid_obs AS fixed_shortage_rate,
           s.min_capacity <> s.max_capacity AS capacity_changed,
           (s.valid_obs_a * 1.0 / t.snapshots_a >= $min_coverage
            AND s.valid_obs_b * 1.0 / t.snapshots_b >= $min_coverage) AS map_eligible
    FROM station s CROSS JOIN totals t
)
SELECT *,
       CASE WHEN map_eligible THEN ROW_NUMBER() OVER (PARTITION BY map_eligible
            ORDER BY rel10_shortage_rate DESC, empty_rate DESC, avg_bikes_available ASC,
                     capacity DESC NULLS LAST, station_id ASC) END AS rel10_rank
FROM rated
ORDER BY map_eligible DESC, rel10_rank NULLS LAST, station_id;
