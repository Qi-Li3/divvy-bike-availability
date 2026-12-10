-- Potential network-wide collection interruptions: intervals longer than {{network_gap_s}} s
-- between consecutive collector insert timestamps across ALL stations. The collector cycles
-- about every 60-120 s and ~50 stations change per cycle, so a long network-wide silence
-- indicates missing collection rather than an unchanged network.
CREATE OR REPLACE TABLE cb_network_gaps AS
WITH t AS (SELECT DISTINCT ts_utc FROM cb_events),
g AS (SELECT LAG(ts_utc) OVER (ORDER BY ts_utc) AS gap_start_utc, ts_utc AS gap_end_utc FROM t)
SELECT gap_start_utc, gap_end_utc, epoch(gap_end_utc - gap_start_utc) AS gap_s
FROM g
WHERE gap_start_utc IS NOT NULL AND epoch(gap_end_utc - gap_start_utc) > {{network_gap_s}};
