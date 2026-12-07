-- Use LAG to identify the start of a shortage episode at each station.
WITH ordered AS (
  SELECT station_id, station_name, snapshot_ts, shortage_flag,
         LAG(shortage_flag) OVER (PARTITION BY station_id ORDER BY snapshot_ts) AS previous_shortage,
         LAG(snapshot_ts) OVER (PARTITION BY station_id ORDER BY snapshot_ts) AS previous_snapshot_ts
  FROM operational_status
  WHERE is_valid_snapshot = TRUE
), marked AS (
  SELECT *,
    CASE WHEN shortage_flag = TRUE AND
      (COALESCE(previous_shortage, FALSE) = FALSE OR
       snapshot_ts - previous_snapshot_ts > INTERVAL '2 minutes')
    THEN 1 ELSE 0 END AS episode_start
  FROM ordered
)
SELECT station_id, any_value(station_name) AS station_name,
       SUM(episode_start) AS shortage_episodes,
       SUM(CASE WHEN shortage_flag THEN 1 ELSE 0 END) AS shortage_snapshots
FROM marked
GROUP BY station_id
HAVING SUM(episode_start) > 0
ORDER BY shortage_episodes DESC, shortage_snapshots DESC;
