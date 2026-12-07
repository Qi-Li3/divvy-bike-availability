-- EDA profile: row counts, missing values, invalid status, stale reports and duration outliers.
SELECT 'trip_rows' AS metric, COUNT(*)::DOUBLE AS value FROM trips
UNION ALL SELECT 'trip_missing_start_station_id', COUNT(*) FILTER (WHERE start_station_id IS NULL)::DOUBLE FROM trips
UNION ALL SELECT 'trip_missing_end_station_id', COUNT(*) FILTER (WHERE end_station_id IS NULL)::DOUBLE FROM trips
UNION ALL SELECT 'trip_duration_over_24h', COUNT(*) FILTER (WHERE duration_outlier)::DOUBLE FROM trips
UNION ALL SELECT 'station_status_rows', COUNT(*)::DOUBLE FROM station_status
UNION ALL SELECT 'station_status_missing_station_id', COUNT(*) FILTER (WHERE station_id IS NULL)::DOUBLE FROM station_status
UNION ALL SELECT 'station_status_missing_station_name', COUNT(*) FILTER (WHERE station_name IS NULL)::DOUBLE FROM station_status
UNION ALL SELECT 'station_status_missing_bikes', COUNT(*) FILTER (WHERE bikes_available IS NULL)::DOUBLE FROM station_status
UNION ALL SELECT 'station_status_negative_bikes', COUNT(*) FILTER (WHERE bikes_available < 0)::DOUBLE FROM station_status
UNION ALL SELECT 'station_status_stale_reports', COUNT(*) FILTER (WHERE is_stale_report)::DOUBLE FROM station_status
UNION ALL SELECT 'station_status_valid_physical', COUNT(*) FILTER (WHERE is_valid_snapshot)::DOUBLE FROM station_status
UNION ALL SELECT 'station_status_shortage', COUNT(*) FILTER (WHERE shortage_flag)::DOUBLE FROM station_status;
