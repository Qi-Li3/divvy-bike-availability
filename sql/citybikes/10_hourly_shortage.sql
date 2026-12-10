-- Hourly pattern across the 30 local dates.
-- universe_* : pooled over all universe stations (composition varies by hour: quiet stations
--              drop out of valid time at night under the 6 h cap).
-- panel_*    : fixed panel of ranking-eligible stations (valid >= 80% of the period). A (date,
--              hour) cell is adequate when panel cell coverage >= {{min_cell_coverage}}. Equal-day
--              statistics use adequate cells only. Hours enter the hour ranking only with
--              >= {{min_adequate_dates}} adequate dates (hour_rankable). times_daily_peak counts, over
--              dates on which every rankable hour is adequate, how often the hour had the date's
--              highest panel rate among rankable hours.
WITH u AS (SELECT * FROM cb_hourly_by_date),
p AS (SELECT * FROM cb_hourly_by_date_panel),
adequate AS (SELECT * FROM p WHERE cell_coverage >= {{min_cell_coverage}}),
hour_ok AS (
    -- hours eligible for ranking: >= {{min_adequate_dates}} adequate dates
    SELECT local_hour FROM adequate GROUP BY 1 HAVING COUNT(*) >= {{min_adequate_dates}}
), peaks AS (
    -- daily peak among ranking-eligible hours, on dates where all of those hours are adequate
    SELECT local_date, arg_max(local_hour, rel10_shortage_rate) AS peak_hour
    FROM adequate WHERE local_hour IN (SELECT local_hour FROM hour_ok)
    GROUP BY 1
    HAVING COUNT(*) = (SELECT COUNT(*) FROM hour_ok)
), uh AS (
    SELECT local_hour,
           COUNT(*) AS dates_observed,
           COUNT(*) FILTER (WHERE cell_coverage >= {{min_cell_coverage}}) AS universe_dates_adequate_coverage,
           MIN(cell_coverage) AS universe_min_cell_coverage,
           SUM(valid_station_hours) AS valid_station_hours,
           SUM(rel10_shortage_station_hours) AS rel10_shortage_station_hours,
           SUM(rel10_shortage_station_hours) / SUM(valid_station_hours) AS rel10_pooled_rate,
           SUM(fixed_shortage_station_hours) / SUM(valid_station_hours) AS fixed_pooled_rate,
           SUM(empty_station_hours) / SUM(valid_station_hours) AS empty_pooled_rate
    FROM u GROUP BY 1
), ph AS (
    SELECT local_hour,
           COUNT(*) FILTER (WHERE cell_coverage >= {{min_cell_coverage}}) AS panel_dates_adequate_coverage,
           MIN(cell_coverage) AS panel_min_cell_coverage,
           AVG(cell_coverage) AS panel_mean_cell_coverage,
           SUM(valid_station_hours) AS panel_valid_station_hours,
           SUM(rel10_shortage_station_hours) / SUM(valid_station_hours) AS panel_rel10_pooled_rate,
           SUM(fixed_shortage_station_hours) / SUM(valid_station_hours) AS panel_fixed_pooled_rate,
           AVG(rel10_shortage_rate) FILTER (WHERE cell_coverage >= {{min_cell_coverage}}) AS panel_rel10_equal_day_mean,
           MIN(rel10_shortage_rate) FILTER (WHERE cell_coverage >= {{min_cell_coverage}}) AS panel_rel10_min_across_dates,
           MAX(rel10_shortage_rate) FILTER (WHERE cell_coverage >= {{min_cell_coverage}}) AS panel_rel10_max_across_dates,
           STDDEV_SAMP(rel10_shortage_rate) FILTER (WHERE cell_coverage >= {{min_cell_coverage}}) AS panel_rel10_sd_across_dates
    FROM p GROUP BY 1
)
SELECT uh.*, ph.* EXCLUDE (local_hour),
       uh.local_hour IN (SELECT local_hour FROM hour_ok) AS hour_rankable,
       (SELECT COUNT(*) FROM peaks WHERE peak_hour = uh.local_hour) AS times_daily_peak,
       (SELECT COUNT(*) FROM peaks) AS dates_with_all_rankable_hours_adequate
FROM uh JOIN ph USING (local_hour)
ORDER BY local_hour;
