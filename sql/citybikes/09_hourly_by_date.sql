-- Station-hour rates for every (local date, local hour) cell, with cell coverage
-- (valid station-hours / stations in the set x 1 h). Run twice by the runner:
--   {{station_set}} = cb_universe        (all stations with any valid duration)
--   {{station_set}} = cb_ranking_panel   (fixed panel: station valid duration >= 80% of the period)
WITH n AS (SELECT COUNT(*) AS universe_stations FROM {{station_set}})
SELECT CAST(h.local_hour_start AS DATE) AS local_date,
       EXTRACT(hour FROM h.local_hour_start)::INTEGER AS local_hour,
       CASE WHEN isodow(CAST(h.local_hour_start AS DATE)) >= 6 THEN 'weekend' ELSE 'weekday' END AS day_type,
       SUM(valid_s_6h) / 3600 AS valid_station_hours,
       SUM(rel10_s_6h) / 3600 AS rel10_shortage_station_hours,
       SUM(fixed_s_6h) / 3600 AS fixed_shortage_station_hours,
       SUM(empty_s_6h) / 3600 AS empty_station_hours,
       SUM(rel10_s_6h) / NULLIF(SUM(valid_s_6h), 0) AS rel10_shortage_rate,
       SUM(fixed_s_6h) / NULLIF(SUM(valid_s_6h), 0) AS fixed_shortage_rate,
       SUM(valid_s_6h) / 3600 / ANY_VALUE(n.universe_stations) AS cell_coverage
FROM cb_station_hour h JOIN {{station_set}} USING (nuid) CROSS JOIN n
GROUP BY 1, 2, 3
ORDER BY 1, 2;
