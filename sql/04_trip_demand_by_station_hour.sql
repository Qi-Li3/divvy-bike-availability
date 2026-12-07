-- Average daily trip departures by station and Chicago local hour.
WITH local_trips AS (
  SELECT *,
         CAST(timezone('America/Chicago', started_at AT TIME ZONE 'UTC') AS DATE) AS local_date,
         EXTRACT(hour FROM timezone('America/Chicago', started_at AT TIME ZONE 'UTC'))::INTEGER AS local_hour
  FROM trips
  WHERE started_at IS NOT NULL
), trip_period AS (
  SELECT date_diff('day', MIN(local_date), MAX(local_date)) + 1 AS days_observed
  FROM local_trips
), station_hour AS (
  SELECT
    start_station_id AS station_id,
    local_hour,
    COUNT(*) AS departures,
    COUNT(*) FILTER (WHERE member_casual = 'casual') AS casual_departures,
    COUNT(*) FILTER (WHERE member_casual = 'member') AS member_departures
  FROM local_trips
  WHERE start_station_id IS NOT NULL
  GROUP BY 1, 2
)
SELECT s.station_id, s.local_hour, s.departures,
       p.days_observed,
       ROUND(s.departures * 1.0 / NULLIF(p.days_observed, 0), 2) AS avg_daily_departures,
       s.casual_departures, s.member_departures
FROM station_hour s CROSS JOIN trip_period p
ORDER BY s.departures DESC;
