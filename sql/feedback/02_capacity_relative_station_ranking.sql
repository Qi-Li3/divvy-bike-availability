-- Station ranking on the ORIGINAL 1,578-snapshot Silver data under four shortage rules.
-- Same eligible observations for every rule; >= 10 eligible observations per station
-- (original Q1 rule). Tie-break order copied from sql/01_station_shortage_rank.sql:
-- rate DESC, empty rate DESC, average bikes ASC, capacity DESC NULLS LAST, station_id ASC.
WITH station AS (
    SELECT station_id,
           any_value(station_name) AS station_name,
           MAX(capacity) AS capacity,
           COUNT(*) AS valid_obs,
           COUNT(*) FILTER (WHERE empty_flag) AS empty_obs,
           COUNT(*) FILTER (WHERE fixed_flag) AS fixed_shortage_obs,
           COUNT(*) FILTER (WHERE rel10_flag) AS rel10_shortage_obs,
           COUNT(*) FILTER (WHERE rel15_flag) AS rel15_shortage_obs,
           COUNT(*) FILTER (WHERE rel20_flag) AS rel20_shortage_obs,
           AVG(bikes_available) AS avg_bikes_available
    FROM status_original
    WHERE eligible_obs
    GROUP BY station_id
    HAVING COUNT(*) >= 10
), rates AS (
    SELECT *,
           empty_obs * 1.0 / valid_obs AS empty_rate,
           fixed_shortage_obs * 1.0 / valid_obs AS fixed_shortage_rate,
           rel10_shortage_obs * 1.0 / valid_obs AS rel10_shortage_rate,
           rel15_shortage_obs * 1.0 / valid_obs AS rel15_shortage_rate,
           rel20_shortage_obs * 1.0 / valid_obs AS rel20_shortage_rate
    FROM station
)
SELECT *,
       ROW_NUMBER() OVER (ORDER BY fixed_shortage_rate DESC, empty_rate DESC, avg_bikes_available ASC,
                                   capacity DESC NULLS LAST, station_id ASC) AS fixed_rank,
       ROW_NUMBER() OVER (ORDER BY rel10_shortage_rate DESC, empty_rate DESC, avg_bikes_available ASC,
                                   capacity DESC NULLS LAST, station_id ASC) AS rel10_rank,
       ROW_NUMBER() OVER (ORDER BY rel15_shortage_rate DESC, empty_rate DESC, avg_bikes_available ASC,
                                   capacity DESC NULLS LAST, station_id ASC) AS rel15_rank,
       ROW_NUMBER() OVER (ORDER BY rel20_shortage_rate DESC, empty_rate DESC, avg_bikes_available ASC,
                                   capacity DESC NULLS LAST, station_id ASC) AS rel20_rank
FROM rates
ORDER BY rel10_rank;
