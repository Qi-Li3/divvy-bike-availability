-- Daily time-weighted shortage (primary 6 h policy), universe stations, Chicago local dates.
-- Rates are pooled station-hour rates: shortage station-hours / valid station-hours.
WITH sd AS (
    SELECT CAST(h.local_hour_start AS DATE) AS local_date, h.*
    FROM cb_station_hour h JOIN cb_universe USING (nuid)
)
SELECT local_date,
       strftime(local_date, '%A') AS weekday,
       CASE WHEN isodow(local_date) >= 6 THEN 'weekend' ELSE 'weekday' END AS day_type,
       COUNT(DISTINCT nuid) FILTER (WHERE valid_s_6h > 0) AS stations_with_valid_duration,
       SUM(valid_s_6h) / 3600 AS valid_station_hours,
       SUM(rel10_s_6h) / 3600 AS rel10_shortage_station_hours,
       SUM(rel15_s_6h) / 3600 AS rel15_shortage_station_hours,
       SUM(rel20_s_6h) / 3600 AS rel20_shortage_station_hours,
       SUM(fixed_s_6h) / 3600 AS fixed_shortage_station_hours,
       SUM(empty_s_6h) / 3600 AS empty_station_hours,
       SUM(rel10_s_6h) / SUM(valid_s_6h) AS rel10_shortage_rate,
       SUM(rel15_s_6h) / SUM(valid_s_6h) AS rel15_shortage_rate,
       SUM(rel20_s_6h) / SUM(valid_s_6h) AS rel20_shortage_rate,
       SUM(fixed_s_6h) / SUM(valid_s_6h) AS fixed_shortage_rate,
       SUM(empty_s_6h) / SUM(valid_s_6h) AS empty_rate,
       (SUM(invalid_s_6h) + SUM(cf_excluded_s_6h) + SUM(network_gap_excluded_s)) / 3600 AS excluded_observed_station_hours
FROM sd
GROUP BY 1
ORDER BY 1;
