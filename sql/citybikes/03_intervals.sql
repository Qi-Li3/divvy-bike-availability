-- State-persistence intervals. LEAD is computed over ALL events of a station BEFORE any
-- validity filtering, so a valid state is never carried through a later invalid event.
-- Interval end candidates:
--   end_raw_utc     next recorded event, or the end of the dump for the station's last event
--   end_unc_utc     end_raw truncated at the first network-wide interruption after the event
--   end_{1h,6h,24h} end_unc capped at start + cap (carry-forward policies; 6 h = primary)
-- Nothing is extrapolated before a station's first event.
CREATE OR REPLACE TABLE cb_intervals AS
WITH ordered AS (
    SELECT e.*,
           LEAD(ts_utc) OVER (PARTITION BY nuid ORDER BY ts_utc) AS next_ts_utc,
           ROW_NUMBER() OVER (PARTITION BY nuid ORDER BY ts_utc) AS event_seq
    FROM cb_events e
), bounded AS (
    SELECT *,
           COALESCE(next_ts_utc, TIMESTAMP '{{data_end_utc}}') AS end_raw_utc,
           next_ts_utc IS NULL AS is_last_event
    FROM ordered
), gapped AS (
    SELECT b.*, g.gap_start_utc AS next_gap_start_utc
    FROM bounded b
    ASOF LEFT JOIN cb_network_gaps g ON b.ts_utc <= g.gap_start_utc
), ends AS (
    SELECT *,
           CASE WHEN next_gap_start_utc IS NOT NULL AND next_gap_start_utc < end_raw_utc
                THEN next_gap_start_utc ELSE end_raw_utc END AS end_unc_utc
    FROM gapped
)
SELECT nuid, event_seq, station_name, latitude, longitude,
       ts_utc AS start_utc, next_ts_utc, is_last_event,
       bikes, slots, renting, is_virtual, is_stale, eligible_state,
       empty_flag, fixed_flag, rel10_flag, rel15_flag, rel20_flag,
       end_raw_utc,
       end_unc_utc,
       LEAST(end_unc_utc, ts_utc + INTERVAL 1 HOUR) AS end_1h_utc,
       LEAST(end_unc_utc, ts_utc + INTERVAL 6 HOUR) AS end_6h_utc,
       LEAST(end_unc_utc, ts_utc + INTERVAL 24 HOUR) AS end_24h_utc,
       epoch(end_raw_utc - ts_utc) AS raw_duration_s
FROM ends;
