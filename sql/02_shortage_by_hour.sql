-- Convert UTC snapshots to Chicago local time before grouping by hour.
WITH hourly AS (
  SELECT
    EXTRACT(hour FROM timezone('America/Chicago', snapshot_ts AT TIME ZONE 'UTC'))::INTEGER AS local_hour,
    COUNT(*) AS valid_snapshots,
    COUNT(*) FILTER (WHERE shortage_flag) AS shortage_snapshots
  FROM operational_status
  WHERE is_valid_snapshot = TRUE
  GROUP BY 1
)
SELECT local_hour, valid_snapshots, shortage_snapshots,
       ROUND(shortage_snapshots * 1.0 / valid_snapshots, 4) AS shortage_rate
FROM hourly
ORDER BY local_hour;
