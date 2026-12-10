-- Weekday vs weekend (Mon-Fri vs Sat-Sun; holidays not separated), by local hour and overall.
-- pooled = station-hour pooled rate; equal_day = mean of daily pooled rates (each day weight 1).
WITH c AS (SELECT * FROM cb_hourly_by_date),
daily AS (SELECT * FROM cb_daily_shortage)
SELECT day_type, local_hour,
       COUNT(DISTINCT local_date) AS dates,
       SUM(valid_station_hours) AS valid_station_hours,
       SUM(rel10_shortage_station_hours) AS rel10_shortage_station_hours,
       SUM(fixed_shortage_station_hours) AS fixed_shortage_station_hours,
       SUM(empty_station_hours) AS empty_station_hours,
       SUM(rel10_shortage_station_hours) / SUM(valid_station_hours) AS rel10_pooled_rate,
       SUM(fixed_shortage_station_hours) / SUM(valid_station_hours) AS fixed_pooled_rate,
       SUM(empty_station_hours) / SUM(valid_station_hours) AS empty_pooled_rate,
       AVG(rel10_shortage_rate) AS rel10_equal_day_mean
FROM c GROUP BY 1, 2
UNION ALL
SELECT day_type, NULL AS local_hour,
       COUNT(*) AS dates,
       SUM(valid_station_hours), SUM(rel10_shortage_station_hours), SUM(fixed_shortage_station_hours),
       SUM(empty_station_hours),
       SUM(rel10_shortage_station_hours) / SUM(valid_station_hours),
       SUM(fixed_shortage_station_hours) / SUM(valid_station_hours),
       SUM(empty_station_hours) / SUM(valid_station_hours),
       AVG(rel10_shortage_rate)
FROM daily GROUP BY 1
ORDER BY day_type, local_hour NULLS FIRST;
