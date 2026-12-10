-- Station-level inter-event interval distribution (raw interval to next recorded event),
-- for intervals starting inside the target period. Shares beyond each carry-forward cap.
WITH iv AS (
    SELECT raw_duration_s, eligible_state, is_last_event
    FROM cb_intervals
    WHERE start_utc >= TIMESTAMP '{{period_start_utc}}' AND start_utc < TIMESTAMP '{{period_end_utc}}'
), groups AS (
    SELECT 'all_intervals' AS interval_group, * FROM iv
    UNION ALL SELECT 'eligible_state_intervals', * FROM iv WHERE eligible_state
)
SELECT interval_group,
       COUNT(*) AS intervals,
       COUNT(*) FILTER (WHERE is_last_event) AS final_intervals_to_dump_end,
       quantile_cont(raw_duration_s / 60, 0.10) AS p10_min,
       quantile_cont(raw_duration_s / 60, 0.25) AS p25_min,
       quantile_cont(raw_duration_s / 60, 0.50) AS median_min,
       quantile_cont(raw_duration_s / 60, 0.75) AS p75_min,
       quantile_cont(raw_duration_s / 60, 0.90) AS p90_min,
       quantile_cont(raw_duration_s / 60, 0.99) AS p99_min,
       MAX(raw_duration_s) / 3600 AS max_hours,
       COUNT(*) FILTER (WHERE raw_duration_s > 3600) AS over_1h,
       COUNT(*) FILTER (WHERE raw_duration_s > 6 * 3600) AS over_6h,
       COUNT(*) FILTER (WHERE raw_duration_s > 24 * 3600) AS over_24h,
       SUM(raw_duration_s) FILTER (WHERE raw_duration_s > 6 * 3600) / SUM(raw_duration_s) AS duration_share_in_intervals_over_6h
FROM groups GROUP BY 1 ORDER BY 1;
