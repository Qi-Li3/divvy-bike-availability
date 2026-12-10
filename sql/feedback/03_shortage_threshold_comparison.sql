-- Fixed vs capacity-relative shortage on the ORIGINAL Silver data (identical observations).
-- Observation-level counts come from status_original; station-level counts and Top-20
-- overlap come from fb_capacity_relative_station_ranking (query 02).
WITH obs AS (
    SELECT COUNT(*) AS valid_obs,
           COUNT(DISTINCT snapshot_ts) AS snapshots,
           COUNT(*) FILTER (WHERE fixed_flag) AS fixed_n,
           COUNT(*) FILTER (WHERE rel10_flag) AS rel10_n,
           COUNT(*) FILTER (WHERE rel15_flag) AS rel15_n,
           COUNT(*) FILTER (WHERE rel20_flag) AS rel20_n
    FROM status_original
    WHERE eligible_obs
), r AS (SELECT * FROM fb_capacity_relative_station_ranking),
per_rule AS (
    SELECT 1 AS rule_order, 'fixed_le_2' AS rule, 'Fixed: bikes <= 2' AS rule_label,
           (SELECT fixed_n FROM obs) AS shortage_obs,
           (SELECT COUNT(*) FROM r WHERE fixed_shortage_rate = 1) AS stations_100pct_shortage,
           (SELECT COUNT(*) FROM r WHERE fixed_shortage_rate = 0) AS stations_0pct_shortage,
           (SELECT COUNT(*) FROM r WHERE fixed_rank <= 20) AS top20_overlap_with_fixed,
           (SELECT fixed_shortage_rate FROM r WHERE fixed_rank = 20) AS rate_at_rank_20,
           (SELECT COUNT(*) FROM r WHERE fixed_shortage_rate = (SELECT fixed_shortage_rate FROM r WHERE fixed_rank = 20)) AS stations_tied_at_rank_20_rate
    UNION ALL
    SELECT 2, 'relative_10pct', 'Relative: bikes <= 10% of capacity (primary)',
           (SELECT rel10_n FROM obs),
           (SELECT COUNT(*) FROM r WHERE rel10_shortage_rate = 1),
           (SELECT COUNT(*) FROM r WHERE rel10_shortage_rate = 0),
           (SELECT COUNT(*) FROM r WHERE rel10_rank <= 20 AND fixed_rank <= 20),
           (SELECT rel10_shortage_rate FROM r WHERE rel10_rank = 20),
           (SELECT COUNT(*) FROM r WHERE rel10_shortage_rate = (SELECT rel10_shortage_rate FROM r WHERE rel10_rank = 20))
    UNION ALL
    SELECT 3, 'relative_15pct', 'Relative: bikes <= 15% of capacity (sensitivity)',
           (SELECT rel15_n FROM obs),
           (SELECT COUNT(*) FROM r WHERE rel15_shortage_rate = 1),
           (SELECT COUNT(*) FROM r WHERE rel15_shortage_rate = 0),
           (SELECT COUNT(*) FROM r WHERE rel15_rank <= 20 AND fixed_rank <= 20),
           (SELECT rel15_shortage_rate FROM r WHERE rel15_rank = 20),
           (SELECT COUNT(*) FROM r WHERE rel15_shortage_rate = (SELECT rel15_shortage_rate FROM r WHERE rel15_rank = 20))
    UNION ALL
    SELECT 4, 'relative_20pct', 'Relative: bikes <= 20% of capacity (sensitivity)',
           (SELECT rel20_n FROM obs),
           (SELECT COUNT(*) FROM r WHERE rel20_shortage_rate = 1),
           (SELECT COUNT(*) FROM r WHERE rel20_shortage_rate = 0),
           (SELECT COUNT(*) FROM r WHERE rel20_rank <= 20 AND fixed_rank <= 20),
           (SELECT rel20_shortage_rate FROM r WHERE rel20_rank = 20),
           (SELECT COUNT(*) FROM r WHERE rel20_shortage_rate = (SELECT rel20_shortage_rate FROM r WHERE rel20_rank = 20))
)
SELECT p.rule_order, p.rule, p.rule_label,
       o.snapshots,
       o.valid_obs,
       p.shortage_obs,
       p.shortage_obs * 1.0 / o.valid_obs AS shortage_rate,
       (SELECT COUNT(*) FROM r) AS stations_ranked_min10_obs,
       p.stations_100pct_shortage,
       p.stations_0pct_shortage,
       p.top20_overlap_with_fixed,
       p.rate_at_rank_20,
       p.stations_tied_at_rank_20_rate
FROM per_rule p CROSS JOIN obs o
ORDER BY p.rule_order;
