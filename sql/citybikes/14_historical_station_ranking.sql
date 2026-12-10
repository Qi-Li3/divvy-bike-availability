-- Station-level October ranking (primary 6 h policy, 10% rule). Ranking eligibility: valid
-- duration >= {{min_station_coverage}} of the {{period_hours}} possible hours. Tie-break order
-- mirrors the original Q1: rate DESC, empty rate DESC, avg bikes ASC, capacity DESC, key ASC.
-- capacity = slots value with the longest valid duration.
WITH cap AS (
    SELECT nuid, arg_max(slots, dur) AS capacity, COUNT(*) AS capacity_values_in_valid_time
    FROM (SELECT nuid, slots,
                 SUM(epoch(LEAST(end_6h_utc, TIMESTAMP '{{period_end_utc}}')
                           - GREATEST(start_utc, TIMESTAMP '{{period_start_utc}}'))) AS dur
          FROM cb_intervals
          WHERE eligible_state
            AND LEAST(end_6h_utc, TIMESTAMP '{{period_end_utc}}') > GREATEST(start_utc, TIMESTAMP '{{period_start_utc}}')
          GROUP BY 1, 2)
    GROUP BY 1
), meta AS (
    SELECT nuid, arg_max(station_name, ts_utc) AS station_name,
           arg_max(latitude, ts_utc) AS latitude, arg_max(longitude, ts_utc) AS longitude,
           arg_max(citybikes_id, ts_utc) AS citybikes_id,
           MIN(slots) AS min_slots, MAX(slots) AS max_slots, COUNT(*) AS events_all_october
    FROM cb_events GROUP BY 1
), st AS (
    SELECT nuid,
           SUM(valid_s_6h) AS valid_s, SUM(rel10_s_6h) AS rel10_s, SUM(rel15_s_6h) AS rel15_s,
           SUM(rel20_s_6h) AS rel20_s, SUM(fixed_s_6h) AS fixed_s, SUM(empty_s_6h) AS empty_s,
           SUM(bike_s_6h) AS bike_s
    FROM cb_station_hour JOIN cb_universe USING (nuid) GROUP BY 1
), days AS (
    SELECT nuid,
           COUNT(*) FILTER (WHERE meets_coverage) AS days_meeting_coverage,
           COUNT(*) FILTER (WHERE meets_coverage AND rel10_rate >= {{high_rate}}) AS days_high_shortage,
           COUNT(*) FILTER (WHERE meets_coverage AND rel10_rate = 1) AS days_full_shortage,
           STDDEV_SAMP(rel10_rate) FILTER (WHERE meets_coverage) AS daily_rate_sd
    FROM cb_daily_station_shortage GROUP BY 1
), rated AS (
    SELECT st.nuid, meta.citybikes_id, meta.station_name, meta.latitude, meta.longitude,
           cap.capacity, meta.min_slots, meta.max_slots, meta.events_all_october,
           st.valid_s / 3600 AS valid_hours,
           st.valid_s / ({{period_hours}} * 3600.0) AS coverage,
           st.rel10_s / st.valid_s AS rel10_shortage_rate,
           st.rel15_s / st.valid_s AS rel15_shortage_rate,
           st.rel20_s / st.valid_s AS rel20_shortage_rate,
           st.fixed_s / st.valid_s AS fixed_shortage_rate,
           st.empty_s / st.valid_s AS empty_rate,
           st.bike_s / st.valid_s AS avg_bikes,
           COALESCE(days.days_meeting_coverage, 0) AS days_meeting_coverage,
           COALESCE(days.days_high_shortage, 0) AS days_high_shortage,
           COALESCE(days.days_full_shortage, 0) AS days_full_shortage,
           days.daily_rate_sd,
           st.valid_s >= {{min_station_coverage}} * {{period_hours}} * 3600 AS ranking_eligible
    FROM st JOIN meta USING (nuid) LEFT JOIN cap USING (nuid) LEFT JOIN days USING (nuid)
)
SELECT *,
       CASE WHEN ranking_eligible THEN ROW_NUMBER() OVER (PARTITION BY ranking_eligible
            ORDER BY rel10_shortage_rate DESC, empty_rate DESC, avg_bikes ASC,
                     capacity DESC NULLS LAST, nuid ASC) END AS rel10_rank
FROM rated
ORDER BY ranking_eligible DESC, rel10_rank NULLS LAST, nuid;
