-- Rank GBFS stations with a station code by shortage severity.
SELECT
    station_id,
    any_value(station_name) AS station_name,
    MAX(capacity) AS capacity,
    COUNT(*) AS valid_snapshots,
    COUNT(*) FILTER (WHERE shortage_flag) AS shortage_snapshots,
    COUNT(*) FILTER (WHERE bikes_available = 0) AS empty_snapshots,
    COUNT(*) FILTER (WHERE shortage_flag) * 1.0
        / COUNT(*) AS shortage_rate,
    COUNT(*) FILTER (WHERE bikes_available = 0) * 1.0
        / COUNT(*) AS empty_rate,
    AVG(bikes_available) AS avg_bikes_available
FROM operational_status
WHERE is_valid_snapshot = TRUE
GROUP BY station_id
HAVING COUNT(*) >= 10
ORDER BY shortage_rate DESC,
         empty_rate DESC,
         avg_bikes_available ASC,
         capacity DESC NULLS LAST,
         station_id ASC;
