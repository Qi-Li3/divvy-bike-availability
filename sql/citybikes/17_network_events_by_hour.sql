-- Network-wide collector activity by Chicago local date and hour (all stations, all states).
SELECT CAST(timezone('America/Chicago', ts_utc AT TIME ZONE 'UTC') AS DATE) AS local_date,
       EXTRACT(hour FROM timezone('America/Chicago', ts_utc AT TIME ZONE 'UTC'))::INTEGER AS local_hour,
       COUNT(*) AS events,
       COUNT(DISTINCT ts_utc) AS collector_timestamps,
       COUNT(DISTINCT nuid) AS stations_with_events
FROM cb_events
WHERE ts_utc >= TIMESTAMP '{{period_start_utc}}' AND ts_utc < TIMESTAMP '{{period_end_utc}}'
GROUP BY 1, 2 ORDER BY 1, 2;
