-- Station x local date time-weighted shortage (primary 6 h policy), universe stations.
-- Station-days without any supported duration are absent (coverage 0).
SELECT h.nuid,
       CAST(h.local_hour_start AS DATE) AS local_date,
       SUM(valid_s_6h) / 3600 AS valid_hours,
       SUM(valid_s_6h) / 86400 AS coverage,
       SUM(valid_s_6h) >= {{min_station_day_coverage}} * 86400 AS meets_coverage,
       SUM(rel10_s_6h) / 3600 AS rel10_hours,
       SUM(fixed_s_6h) / 3600 AS fixed_hours,
       SUM(empty_s_6h) / 3600 AS empty_hours,
       SUM(rel10_s_6h) / NULLIF(SUM(valid_s_6h), 0) AS rel10_rate,
       SUM(fixed_s_6h) / NULLIF(SUM(valid_s_6h), 0) AS fixed_rate,
       SUM(empty_s_6h) / NULLIF(SUM(valid_s_6h), 0) AS empty_rate,
       SUM(bike_s_6h) / NULLIF(SUM(valid_s_6h), 0) AS avg_bikes
FROM cb_station_hour h JOIN cb_universe USING (nuid)
GROUP BY 1, 2
ORDER BY 1, 2;
