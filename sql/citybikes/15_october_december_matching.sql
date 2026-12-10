-- One-to-one matching of CityBikes native IDs (nuid) to December GBFS station_id.
-- dec_dim  : committed Silver station dimension (2,085 Dec 6/7 GBFS locations)
-- dec_rank : committed outputs/feedback_revision/extended_station_ranking.csv (Dec 5-9 windows)
-- A match is "verified" when the IDs are equal (each unique on both sides) and coordinates
-- agree within {{max_match_distance_m}} m. Capacity agreement is reported, not required.
WITH oct AS (
    SELECT nuid, arg_max(station_name, ts_utc) AS oct_name,
           arg_max(latitude, ts_utc) AS oct_lat, arg_max(longitude, ts_utc) AS oct_lon
    FROM cb_events GROUP BY 1
), joined AS (
    SELECT COALESCE(o.nuid, d.station_id) AS station_key,
           o.nuid IS NOT NULL AS in_october, d.station_id IS NOT NULL AS in_december,
           o.oct_name, d.station_name AS dec_name, o.oct_lat, o.oct_lon,
           d.latitude AS dec_lat, d.longitude AS dec_lon, d.capacity AS dec_capacity_metadata
    FROM oct o FULL OUTER JOIN dec_dim d ON o.nuid = d.station_id
)
SELECT j.*,
       2 * 6371000 * asin(sqrt(power(sin(radians(j.dec_lat - j.oct_lat) / 2), 2)
           + cos(radians(j.oct_lat)) * cos(radians(j.dec_lat))
             * power(sin(radians(j.dec_lon - j.oct_lon) / 2), 2))) AS coordinate_distance_m,
       h.capacity AS oct_capacity, h.coverage AS oct_coverage, h.ranking_eligible AS oct_ranking_eligible,
       h.rel10_shortage_rate AS oct_rel10_rate, h.empty_rate AS oct_empty_rate,
       h.fixed_shortage_rate AS oct_fixed_rate, h.rel10_rank AS oct_rank,
       r.capacity AS dec_capacity, r.map_eligible AS dec_eligible, r.valid_obs AS dec_valid_obs,
       r.rel10_shortage_rate AS dec_rel10_rate, r.empty_rate AS dec_empty_rate,
       r.fixed_shortage_rate AS dec_fixed_rate, r.rel10_rank AS dec_rank
FROM joined j
LEFT JOIN cb_historical_station_ranking h ON h.nuid = j.station_key AND j.in_october
LEFT JOIN dec_rank r ON r.station_id = j.station_key AND j.in_december
ORDER BY j.station_key;
