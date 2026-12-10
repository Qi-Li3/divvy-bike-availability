-- Matched-time comparison grid (Chicago local time, end exclusive):
--   Window A: 2026-12-05 23:00 -> 2026-12-06 01:00
--   Window B: 2026-12-08 23:00 -> 2026-12-09 01:00
-- At most one collected snapshot per (local hour, minute) slot per window (earliest kept);
-- a slot is "common" when both windows observed it.
WITH snaps AS (
    SELECT DISTINCT snapshot_ts, local_ts FROM status_extended
), in_interval AS (
    SELECT *,
           CASE WHEN local_ts >= TIMESTAMP '2026-12-05 23:00:00' AND local_ts < TIMESTAMP '2026-12-06 01:00:00' THEN 'A'
                WHEN local_ts >= TIMESTAMP '2026-12-08 23:00:00' AND local_ts < TIMESTAMP '2026-12-09 01:00:00' THEN 'B'
           END AS observation_window,
           EXTRACT(hour FROM local_ts)::INTEGER AS slot_hour,
           EXTRACT(minute FROM local_ts)::INTEGER AS slot_minute
    FROM snaps
), slotted AS (
    SELECT *,
           ROW_NUMBER() OVER (PARTITION BY observation_window, slot_hour, slot_minute ORDER BY snapshot_ts) AS rn,
           COUNT(*) OVER (PARTITION BY observation_window, slot_hour, slot_minute) AS snapshots_in_slot
    FROM in_interval
    WHERE observation_window IS NOT NULL
), presence AS (
    SELECT slot_hour, slot_minute, COUNT(DISTINCT observation_window) AS windows_observed
    FROM slotted WHERE rn = 1 GROUP BY 1, 2
)
SELECT s.observation_window, s.slot_hour, s.slot_minute, s.snapshot_ts, s.local_ts,
       s.snapshots_in_slot,
       p.windows_observed = 2 AS is_common_slot
FROM slotted s
JOIN presence p USING (slot_hour, slot_minute)
WHERE s.rn = 1
ORDER BY s.observation_window, s.snapshot_ts;
