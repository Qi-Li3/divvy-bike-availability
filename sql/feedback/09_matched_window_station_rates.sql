-- Station-level matched-time stability (primary rule: bikes <= 10% of capacity).
-- Uses ONLY common minute slots from query 06, so both windows have the same observation
-- opportunities. Parameter $min_coverage = minimum share of common slots with an eligible
-- observation required in EACH window.
-- Eligibility: present in both windows, coded in both windows' metadata, capacity > 2 and
-- identical capacity in both windows, and coverage >= $min_coverage in both windows.
WITH ms AS (
    SELECT snapshot_ts, observation_window
    FROM fb_matched_time_snapshots WHERE is_common_slot
), slots AS (
    SELECT COUNT(*) FILTER (WHERE observation_window = 'A') AS common_slots_a,
           COUNT(*) FILTER (WHERE observation_window = 'B') AS common_slots_b
    FROM ms
), obs AS (
    SELECT e.* FROM status_extended e JOIN ms USING (snapshot_ts, observation_window)
), sw AS (
    SELECT station_id, observation_window,
           arg_max(station_name, snapshot_ts) AS station_name,
           bool_and(is_coded) AS coded_all_rows,
           MIN(capacity) AS min_capacity,
           MAX(capacity) AS max_capacity,
           COUNT(*) AS rows_in_slots,
           COUNT(*) FILTER (WHERE eligible_obs) AS valid_obs,
           COUNT(*) FILTER (WHERE rel10_flag) AS rel10_obs,
           COUNT(*) FILTER (WHERE empty_flag) AS empty_obs,
           COUNT(*) FILTER (WHERE fixed_flag) AS fixed_obs,
           AVG(bikes_available) FILTER (WHERE eligible_obs) AS avg_bikes
    FROM obs GROUP BY 1, 2
), paired AS (
    SELECT COALESCE(a.station_id, b.station_id) AS station_id,
           COALESCE(b.station_name, a.station_name) AS station_name,
           a.max_capacity AS capacity_a, b.max_capacity AS capacity_b,
           (a.min_capacity = a.max_capacity AND b.min_capacity = b.max_capacity) AS capacity_constant_within_windows,
           a.coded_all_rows AS coded_a, b.coded_all_rows AS coded_b,
           s.common_slots_a, s.common_slots_b,
           COALESCE(a.valid_obs, 0) AS valid_obs_a, COALESCE(b.valid_obs, 0) AS valid_obs_b,
           COALESCE(a.valid_obs, 0) * 1.0 / s.common_slots_a AS coverage_a,
           COALESCE(b.valid_obs, 0) * 1.0 / s.common_slots_b AS coverage_b,
           a.rel10_obs AS rel10_obs_a, b.rel10_obs AS rel10_obs_b,
           a.rel10_obs * 1.0 / NULLIF(a.valid_obs, 0) AS rel10_rate_a,
           b.rel10_obs * 1.0 / NULLIF(b.valid_obs, 0) AS rel10_rate_b,
           a.empty_obs * 1.0 / NULLIF(a.valid_obs, 0) AS empty_rate_a,
           b.empty_obs * 1.0 / NULLIF(b.valid_obs, 0) AS empty_rate_b,
           a.fixed_obs * 1.0 / NULLIF(a.valid_obs, 0) AS fixed_rate_a,
           b.fixed_obs * 1.0 / NULLIF(b.valid_obs, 0) AS fixed_rate_b,
           a.avg_bikes AS avg_bikes_a, b.avg_bikes AS avg_bikes_b
    FROM (SELECT * FROM sw WHERE observation_window = 'A') a
    FULL OUTER JOIN (SELECT * FROM sw WHERE observation_window = 'B') b USING (station_id)
    CROSS JOIN slots s
), classified AS (
    SELECT *,
           CASE WHEN capacity_a IS NULL OR capacity_b IS NULL THEN 'not_in_both_windows'
                WHEN NOT (coded_a AND coded_b) THEN 'not_coded_in_both_windows'
                WHEN capacity_a <= 2 OR capacity_b <= 2 THEN 'capacity_le_2'
                WHEN capacity_a <> capacity_b OR NOT capacity_constant_within_windows THEN 'capacity_changed'
                WHEN coverage_a < $min_coverage OR coverage_b < $min_coverage THEN 'coverage_below_threshold'
           END AS exclusion_reason
    FROM paired
), flagged AS (
    SELECT *, exclusion_reason IS NULL AS eligible FROM classified
)
SELECT *,
       rel10_rate_b - rel10_rate_a AS rel10_rate_change_b_minus_a,
       CASE WHEN eligible THEN ROW_NUMBER() OVER (PARTITION BY eligible ORDER BY rel10_rate_a DESC, empty_rate_a DESC,
            avg_bikes_a ASC, capacity_a DESC NULLS LAST, station_id ASC) END AS rank_a,
       CASE WHEN eligible THEN ROW_NUMBER() OVER (PARTITION BY eligible ORDER BY rel10_rate_b DESC, empty_rate_b DESC,
            avg_bikes_b ASC, capacity_b DESC NULLS LAST, station_id ASC) END AS rank_b,
       -- Average rank for ties (used for Spearman): first rank of tie group + (group size - 1) / 2.
       CASE WHEN eligible THEN RANK() OVER (PARTITION BY eligible ORDER BY rel10_rate_a DESC)
            + (COUNT(*) OVER (PARTITION BY eligible, rel10_rate_a) - 1) / 2.0 END AS avg_rank_a,
       CASE WHEN eligible THEN RANK() OVER (PARTITION BY eligible ORDER BY rel10_rate_b DESC)
            + (COUNT(*) OVER (PARTITION BY eligible, rel10_rate_b) - 1) / 2.0 END AS avg_rank_b
FROM flagged
ORDER BY eligible DESC, rank_a NULLS LAST, station_id;
