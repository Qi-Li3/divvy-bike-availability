-- Historical demand vs observed shortage at the same station-hour.
-- Match historical station IDs through GBFS short_name.
-- Exclude unmapped stations and stations with no historical records.
-- Descriptive association only; not evidence of causality.

WITH local_trips AS (
    SELECT *,
           CAST(timezone('America/Chicago',
                started_at AT TIME ZONE 'UTC') AS DATE) AS local_date,
           EXTRACT(hour FROM timezone('America/Chicago',
                started_at AT TIME ZONE 'UTC'))::INTEGER AS local_hour
    FROM trips
    WHERE started_at IS NOT NULL
),
trip_period AS (
    SELECT date_diff('day', MIN(local_date),
                     MAX(local_date)) + 1 AS days_observed
    FROM local_trips
),
status_hour AS (
    SELECT station_id,
           EXTRACT(hour FROM timezone('America/Chicago',
                snapshot_ts AT TIME ZONE 'UTC'))::INTEGER AS local_hour,
           COUNT(*) AS valid_snapshots,
           COUNT(*) FILTER (WHERE shortage_flag) AS shortage_snapshots,
           AVG(CASE WHEN shortage_flag THEN 1.0 ELSE 0.0 END)
               AS shortage_rate
    FROM operational_status
    WHERE is_valid_snapshot = TRUE
    GROUP BY 1, 2
    HAVING COUNT(*) >= 10
),
trip_hour AS (
    SELECT TRIM(start_station_id) AS trip_station_id,
           local_hour,
           COUNT(*) AS departures
    FROM local_trips
    WHERE start_station_id IS NOT NULL
    GROUP BY 1, 2
),
historical_stations AS (
    SELECT DISTINCT trip_station_id
    FROM trip_hour
)
SELECT s.station_id,
       m.trip_station_id,
       s.local_hour,
       s.valid_snapshots,
       s.shortage_snapshots,
       s.shortage_rate AS shortage_rate,
       COALESCE(t.departures, 0) AS departures_in_trip_period,
       p.days_observed,
       COALESCE(t.departures, 0) * 1.0 /
             NULLIF(p.days_observed, 0) AS avg_daily_departures
FROM status_hour s
INNER JOIN station_id_mapping m
    ON s.station_id = m.station_id
INNER JOIN historical_stations h
    ON m.trip_station_id = h.trip_station_id
LEFT JOIN trip_hour t
    ON m.trip_station_id = t.trip_station_id
    AND s.local_hour = t.local_hour
CROSS JOIN trip_period p
ORDER BY s.shortage_rate DESC, avg_daily_departures DESC;
