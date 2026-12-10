-- Data-quality profile of the raw dump (all October UTC rows, before period restriction).
SELECT 'records' AS metric, COUNT(*)::DOUBLE AS value FROM cb_events
UNION ALL SELECT 'distinct_citybikes_id', COUNT(DISTINCT citybikes_id) FROM cb_events
UNION ALL SELECT 'distinct_nuid', COUNT(DISTINCT nuid) FROM cb_events
UNION ALL SELECT 'distinct_id_nuid_pairs', COUNT(DISTINCT (citybikes_id, nuid)) FROM cb_events
UNION ALL SELECT 'distinct_names', COUNT(DISTINCT station_name) FROM cb_events
UNION ALL SELECT 'nuid_differs_from_extra_uid', COUNT(*) FILTER (WHERE nuid IS DISTINCT FROM extra_uid) FROM cb_events
UNION ALL SELECT 'first_timestamp_epoch', epoch(MIN(ts_utc)) FROM cb_events
UNION ALL SELECT 'last_timestamp_epoch', epoch(MAX(ts_utc)) FROM cb_events
UNION ALL SELECT 'observed_utc_dates', COUNT(DISTINCT CAST(ts_utc AS DATE)) FROM cb_events
UNION ALL SELECT 'missing_nuid', COUNT(*) FILTER (WHERE nuid IS NULL) FROM cb_events
UNION ALL SELECT 'missing_bikes', COUNT(*) FILTER (WHERE bikes IS NULL) FROM cb_events
UNION ALL SELECT 'missing_free', COUNT(*) FILTER (WHERE free IS NULL) FROM cb_events
UNION ALL SELECT 'missing_coordinates', COUNT(*) FILTER (WHERE latitude IS NULL OR longitude IS NULL) FROM cb_events
UNION ALL SELECT 'missing_slots', COUNT(*) FILTER (WHERE slots IS NULL) FROM cb_events
UNION ALL SELECT 'missing_renting', COUNT(*) FILTER (WHERE renting IS NULL) FROM cb_events
UNION ALL SELECT 'missing_virtual', COUNT(*) FILTER (WHERE is_virtual IS NULL) FROM cb_events
UNION ALL SELECT 'missing_last_updated', COUNT(*) FILTER (WHERE last_updated_utc IS NULL) FROM cb_events
UNION ALL SELECT 'negative_bikes', COUNT(*) FILTER (WHERE bikes < 0) FROM cb_events
UNION ALL SELECT 'negative_free', COUNT(*) FILTER (WHERE free < 0) FROM cb_events
UNION ALL SELECT 'bikes_gt_slots', COUNT(*) FILTER (WHERE bikes > slots) FROM cb_events
UNION ALL SELECT 'bikes_plus_free_gt_slots', COUNT(*) FILTER (WHERE bikes + free > slots) FROM cb_events
UNION ALL SELECT 'bikes_plus_free_lt_slots', COUNT(*) FILTER (WHERE bikes + free < slots) FROM cb_events
UNION ALL SELECT 'virtual_true_rows', COUNT(*) FILTER (WHERE is_virtual) FROM cb_events
UNION ALL SELECT 'renting_0_rows', COUNT(*) FILTER (WHERE renting = 0) FROM cb_events
UNION ALL SELECT 'returning_0_rows', COUNT(*) FILTER (WHERE returning_flag = 0) FROM cb_events
UNION ALL SELECT 'stale_rows', COUNT(*) FILTER (WHERE is_stale) FROM cb_events
UNION ALL SELECT 'stale_rows_age_gt_3600s', COUNT(*) FILTER (WHERE source_age_s > 3600) FROM cb_events
UNION ALL SELECT 'source_age_median_s', quantile_cont(source_age_s, 0.5) FROM cb_events
UNION ALL SELECT 'source_age_p90_s', quantile_cont(source_age_s, 0.9) FROM cb_events
UNION ALL SELECT 'source_age_p95_fresh_rows_s', quantile_cont(source_age_s, 0.95) FILTER (WHERE NOT is_stale) FROM cb_events
UNION ALL SELECT 'slots_le_2_rows', COUNT(*) FILTER (WHERE slots <= 2) FROM cb_events
UNION ALL SELECT 'stations_max_slots_le_2', COUNT(*) FROM (SELECT nuid FROM cb_events GROUP BY nuid HAVING MAX(slots) <= 2)
UNION ALL SELECT 'stations_any_slots_le_2', COUNT(DISTINCT nuid) FILTER (WHERE slots <= 2) FROM cb_events
UNION ALL SELECT 'stations_with_capacity_change', COUNT(*) FROM (SELECT nuid FROM cb_events GROUP BY nuid HAVING COUNT(DISTINCT slots) > 1)
UNION ALL SELECT 'stations_with_name_change', COUNT(*) FROM (SELECT nuid FROM cb_events GROUP BY nuid HAVING COUNT(DISTINCT station_name) > 1)
UNION ALL SELECT 'stations_with_coordinate_change', COUNT(*) FROM (SELECT nuid FROM cb_events GROUP BY nuid HAVING COUNT(DISTINCT (latitude, longitude)) > 1)
UNION ALL SELECT 'duplicate_nuid_timestamp_rows', COUNT(*) - COUNT(DISTINCT (nuid, ts_utc)) FROM cb_events
UNION ALL SELECT 'conflicting_nuid_timestamp_groups', COUNT(*) FROM (SELECT nuid, ts_utc FROM cb_events GROUP BY ALL HAVING COUNT(DISTINCT (bikes, free)) > 1)
UNION ALL SELECT 'consecutive_unchanged_states', COUNT(*) FILTER (WHERE bikes = pb AND free = pf)
    FROM (SELECT bikes, free, LAG(bikes) OVER w AS pb, LAG(free) OVER w AS pf FROM cb_events WINDOW w AS (PARTITION BY nuid ORDER BY ts_utc))
UNION ALL SELECT 'eligible_state_rows', COUNT(*) FILTER (WHERE eligible_state) FROM cb_events
UNION ALL SELECT 'stations_with_any_eligible_row', COUNT(DISTINCT nuid) FILTER (WHERE eligible_state) FROM cb_events
UNION ALL SELECT 'distinct_collector_timestamps', COUNT(DISTINCT ts_utc) FROM cb_events
UNION ALL SELECT 'max_network_gap_s', MAX(g) FROM (SELECT epoch(ts_utc - LAG(ts_utc) OVER (ORDER BY ts_utc)) AS g FROM (SELECT DISTINCT ts_utc FROM cb_events));
