-- Compare rider types across weekday and hour.
SELECT
  strftime(timezone('America/Chicago', started_at AT TIME ZONE 'UTC'), '%A') AS local_weekday,
  EXTRACT(hour FROM timezone('America/Chicago', started_at AT TIME ZONE 'UTC'))::INTEGER AS local_hour,
  member_casual,
  COUNT(*) AS trips
FROM trips
WHERE started_at IS NOT NULL AND member_casual IN ('member', 'casual')
GROUP BY 1, 2, 3
ORDER BY local_weekday, local_hour, member_casual;
