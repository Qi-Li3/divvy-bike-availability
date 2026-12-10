-- Average daily trip departures by Chicago local hour, weekday vs weekend, for the
-- local calendar period [$period_start, $period_end] (inclusive dates).
-- Denominator = number of CALENDAR days of each day type in the period (not days with trips).
-- Departures are observed completed trips, not unmet demand and not station inventory.
WITH calendar AS (
    SELECT CAST(d AS DATE) AS local_date
    FROM generate_series(CAST($period_start AS DATE)::TIMESTAMP,
                         CAST($period_end AS DATE)::TIMESTAMP, INTERVAL 1 DAY) t(d)
), calendar_typed AS (
    SELECT local_date,
           CASE WHEN isodow(local_date) >= 6 THEN 'weekend' ELSE 'weekday' END AS day_type
    FROM calendar
), day_counts AS (
    SELECT day_type, COUNT(*) AS calendar_days FROM calendar_typed GROUP BY 1
), local_trips AS (
    SELECT CAST(timezone('America/Chicago', started_at AT TIME ZONE 'UTC') AS DATE) AS local_date,
           EXTRACT(hour FROM timezone('America/Chicago', started_at AT TIME ZONE 'UTC'))::INTEGER AS local_hour,
           start_station_id, member_casual
    FROM trips
    WHERE started_at IS NOT NULL
), counts AS (
    SELECT c.day_type, t.local_hour,
           COUNT(*) AS departures,
           COUNT(t.start_station_id) AS departures_with_start_station,
           COUNT(*) FILTER (WHERE t.member_casual = 'member') AS member_departures,
           COUNT(*) FILTER (WHERE t.member_casual = 'casual') AS casual_departures,
           COUNT(DISTINCT t.local_date) AS dates_with_departures
    FROM local_trips t
    JOIN calendar_typed c USING (local_date)
    GROUP BY 1, 2
), grid AS (
    SELECT d.day_type, d.calendar_days, h.local_hour
    FROM day_counts d CROSS JOIN (SELECT range::INTEGER AS local_hour FROM range(24)) h
)
SELECT CAST($period_start AS DATE) AS period_start_local,
       CAST($period_end AS DATE) AS period_end_local,
       g.day_type, g.local_hour, g.calendar_days,
       COALESCE(c.departures, 0) AS departures,
       COALESCE(c.departures, 0) * 1.0 / g.calendar_days AS avg_daily_departures,
       COALESCE(c.departures_with_start_station, 0) AS departures_with_start_station,
       COALESCE(c.departures_with_start_station, 0) * 1.0 / g.calendar_days AS avg_daily_departures_with_start_station,
       COALESCE(c.member_departures, 0) AS member_departures,
       COALESCE(c.casual_departures, 0) AS casual_departures,
       COALESCE(c.dates_with_departures, 0) AS dates_with_departures,
       COALESCE(c.departures, 0) * 1.0
           / SUM(COALESCE(c.departures, 0)) OVER (PARTITION BY g.day_type) AS share_of_day_type_departures
FROM grid g
LEFT JOIN counts c USING (day_type, local_hour)
ORDER BY g.day_type, g.local_hour;
