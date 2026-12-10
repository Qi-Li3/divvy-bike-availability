-- Network event coverage and station duration decomposition by Chicago local date (primary
-- 6 h policy). For universe stations: possible = stations x 24 h = valid + invalid-state +
-- carry-forward-excluded + network-gap-excluded + unobserved (before a station's first event).
WITH ev AS (
    SELECT CAST(timezone('America/Chicago', ts_utc AT TIME ZONE 'UTC') AS DATE) AS local_date,
           COUNT(*) AS events,
           COUNT(DISTINCT nuid) AS stations_with_events,
           COUNT(DISTINCT ts_utc) AS collector_timestamps,
           COUNT(DISTINCT EXTRACT(hour FROM timezone('America/Chicago', ts_utc AT TIME ZONE 'UTC'))) AS local_hours_with_events
    FROM cb_events GROUP BY 1
), sd AS (
    SELECT h.nuid, CAST(h.local_hour_start AS DATE) AS local_date,
           SUM(observed_raw_s) AS raw_s, SUM(network_gap_excluded_s) AS gap_s,
           SUM(valid_s_6h) AS valid_s, SUM(invalid_s_6h) AS invalid_s, SUM(cf_excluded_s_6h) AS cf_s
    FROM cb_station_hour h JOIN cb_universe USING (nuid) GROUP BY 1, 2
), days AS (
    SELECT CAST(d AS DATE) AS local_date
    FROM generate_series(TIMESTAMP '{{period_start_local}}', TIMESTAMP '{{period_last_day_local}}', INTERVAL 1 DAY) t(d)
), sdd AS (
    SELECT local_date,
           SUM(valid_s) AS valid_s, SUM(invalid_s) AS invalid_s, SUM(cf_s) AS cf_s, SUM(gap_s) AS gap_s,
           SUM(raw_s) AS raw_s,
           COUNT(*) FILTER (WHERE valid_s >= {{min_station_day_coverage}} * 86400) AS station_days_meeting_coverage
    FROM sd GROUP BY 1
), n AS (SELECT COUNT(*) AS universe_stations FROM cb_universe)
SELECT d.local_date,
       strftime(d.local_date, '%A') AS weekday,
       CASE WHEN isodow(d.local_date) >= 6 THEN 'weekend' ELSE 'weekday' END AS day_type,
       ev.events, ev.stations_with_events, ev.collector_timestamps, ev.local_hours_with_events,
       n.universe_stations,
       n.universe_stations * 24.0 AS possible_station_hours,
       COALESCE(sdd.valid_s, 0) / 3600 AS valid_station_hours,
       COALESCE(sdd.invalid_s, 0) / 3600 AS invalid_state_station_hours,
       COALESCE(sdd.cf_s, 0) / 3600 AS carry_forward_excluded_station_hours,
       COALESCE(sdd.gap_s, 0) / 3600 AS network_gap_excluded_station_hours,
       n.universe_stations * 24.0 - COALESCE(sdd.raw_s, 0) / 3600 AS unobserved_station_hours,
       COALESCE(sdd.valid_s, 0) / 3600 / (n.universe_stations * 24.0) AS valid_coverage,
       COALESCE(sdd.station_days_meeting_coverage, 0) AS station_days_meeting_coverage,
       COALESCE(sdd.valid_s, 0) / 86400 / n.universe_stations AS mean_station_valid_coverage
FROM days d
CROSS JOIN n
LEFT JOIN ev USING (local_date)
LEFT JOIN sdd USING (local_date)
ORDER BY d.local_date;
