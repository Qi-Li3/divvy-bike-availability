-- Identity structure: CityBikes id vs native nuid (= extra.uid = GBFS station_id).
-- Lists every id or nuid involved in a one-to-many relation; nothing is merged by name.
WITH pairs AS (
    SELECT citybikes_id, nuid,
           COUNT(*) AS records,
           MIN(ts_utc) AS first_utc, MAX(ts_utc) AS last_utc,
           arg_max(station_name, ts_utc) AS latest_name,
           COUNT(DISTINCT station_name) AS names,
           string_agg(DISTINCT station_name, ' | ') AS all_names
    FROM cb_events GROUP BY 1, 2
), id_n AS (SELECT citybikes_id, COUNT(*) AS nuids_per_id FROM pairs GROUP BY 1),
   nu_n AS (SELECT nuid, COUNT(*) AS ids_per_nuid FROM pairs GROUP BY 1)
SELECT p.*, i.nuids_per_id, n.ids_per_nuid,
       CASE WHEN i.nuids_per_id > 1 THEN 'citybikes_id_shared_by_multiple_nuids'
            WHEN n.ids_per_nuid > 1 THEN 'nuid_with_multiple_citybikes_ids'
            WHEN p.names > 1 THEN 'one_to_one_renamed'
            ELSE 'one_to_one' END AS relation
FROM pairs p JOIN id_n i USING (citybikes_id) JOIN nu_n n USING (nuid)
WHERE i.nuids_per_id > 1 OR n.ids_per_nuid > 1 OR p.names > 1
ORDER BY relation, citybikes_id, first_utc;
