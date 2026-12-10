-- Carry-forward cap sensitivity (same universe, same events, same eligibility).
-- uncapped = state carried to the next recorded event (or dump end), bounded only by
-- network-wide interruptions. valid_excluded_vs_uncapped = valid-state time dropped by the cap;
-- rel10_share_of_excluded shows whether the dropped time is disproportionately shortage
-- (selection-bias diagnostic: quiet / persistently empty stations change state rarely).
WITH t AS (
    SELECT SUM(valid_s_1h) v1, SUM(rel10_s_1h) r1, SUM(fixed_s_1h) f1, SUM(empty_s_1h) e1,
           SUM(valid_s_6h) v6, SUM(rel10_s_6h) r6, SUM(fixed_s_6h) f6, SUM(empty_s_6h) e6,
           SUM(valid_s_24h) v24, SUM(rel10_s_24h) r24, SUM(fixed_s_24h) f24, SUM(empty_s_24h) e24,
           SUM(valid_s_unc) vu, SUM(rel10_s_unc) ru, SUM(fixed_s_unc) fu, SUM(empty_s_unc) eu
    FROM cb_station_hour JOIN cb_universe USING (nuid)
), n AS (SELECT COUNT(*) * {{period_hours}} * 3600.0 AS possible_s FROM cb_universe),
st AS (
    SELECT nuid, SUM(valid_s_1h) v1, SUM(valid_s_6h) v6, SUM(valid_s_24h) v24, SUM(valid_s_unc) vu
    FROM cb_station_hour JOIN cb_universe USING (nuid) GROUP BY 1
), elig AS (
    SELECT COUNT(*) FILTER (WHERE v1 >= {{min_station_coverage}} * {{period_hours}} * 3600) e1,
           COUNT(*) FILTER (WHERE v6 >= {{min_station_coverage}} * {{period_hours}} * 3600) e6,
           COUNT(*) FILTER (WHERE v24 >= {{min_station_coverage}} * {{period_hours}} * 3600) e24,
           COUNT(*) FILTER (WHERE vu >= {{min_station_coverage}} * {{period_hours}} * 3600) eu
    FROM st
), rows AS (
    SELECT 1 AS policy_order, '1h_cap' AS policy, v1 AS v, r1 AS r, f1 AS f, e1 AS e, (SELECT e1 FROM elig) AS ranked FROM t
    UNION ALL SELECT 2, '6h_cap_primary', v6, r6, f6, e6, (SELECT e6 FROM elig) FROM t
    UNION ALL SELECT 3, '24h_cap', v24, r24, f24, e24, (SELECT e24 FROM elig) FROM t
    UNION ALL SELECT 4, 'uncapped_network_supported', vu, ru, fu, eu, (SELECT eu FROM elig) FROM t
)
SELECT policy_order, policy,
       v / 3600 AS valid_station_hours,
       v / n.possible_s AS valid_coverage,
       r / 3600 AS rel10_shortage_station_hours,
       r / v AS rel10_shortage_rate,
       f / v AS fixed_shortage_rate,
       e / v AS empty_rate,
       (t.vu - v) / 3600 AS valid_excluded_vs_uncapped_station_hours,
       (t.ru - r) / NULLIF(t.vu - v, 0) AS rel10_share_of_excluded,
       ranked AS stations_meeting_overall_coverage
FROM rows CROSS JOIN n CROSS JOIN t
ORDER BY policy_order;
