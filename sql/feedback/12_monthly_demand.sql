-- Monthly and seasonal observed departures for complete Chicago local months
-- 2025-10-01 .. 2026-09-30, normalized by calendar days of each day type.
WITH calendar AS (
    SELECT CAST(d AS DATE) AS local_date
    FROM generate_series(TIMESTAMP '2025-10-01', TIMESTAMP '2026-09-30', INTERVAL 1 DAY) t(d)
), cal AS (
    SELECT local_date, strftime(local_date, '%Y-%m') AS local_month,
           CASE WHEN isodow(local_date) >= 6 THEN 'weekend' ELSE 'weekday' END AS day_type
    FROM calendar
), days AS (
    SELECT local_month,
           COUNT(*) AS calendar_days,
           COUNT(*) FILTER (WHERE day_type = 'weekday') AS weekday_days,
           COUNT(*) FILTER (WHERE day_type = 'weekend') AS weekend_days
    FROM cal GROUP BY 1
), trips_local AS (
    SELECT CAST(timezone('America/Chicago', started_at AT TIME ZONE 'UTC') AS DATE) AS local_date
    FROM trips WHERE started_at IS NOT NULL
), counts AS (
    SELECT c.local_month,
           COUNT(*) AS departures,
           COUNT(*) FILTER (WHERE c.day_type = 'weekday') AS weekday_departures,
           COUNT(*) FILTER (WHERE c.day_type = 'weekend') AS weekend_departures
    FROM trips_local t JOIN cal c USING (local_date)
    GROUP BY 1
)
SELECT d.local_month,
       CASE WHEN month(strptime(d.local_month, '%Y-%m')) IN (12, 1, 2) THEN 'winter (Dec-Feb)'
            WHEN month(strptime(d.local_month, '%Y-%m')) IN (3, 4, 5) THEN 'spring (Mar-May)'
            WHEN month(strptime(d.local_month, '%Y-%m')) IN (6, 7, 8) THEN 'summer (Jun-Aug)'
            ELSE 'autumn (Sep-Nov)' END AS meteorological_season,
       d.calendar_days, d.weekday_days, d.weekend_days,
       c.departures, c.weekday_departures, c.weekend_departures,
       c.departures * 1.0 / d.calendar_days AS avg_daily_departures,
       c.weekday_departures * 1.0 / d.weekday_days AS avg_weekday_departures,
       c.weekend_departures * 1.0 / d.weekend_days AS avg_weekend_departures
FROM days d JOIN counts c USING (local_month)
ORDER BY d.local_month;
