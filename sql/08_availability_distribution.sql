-- Distribution of valid physical-station snapshots by available-bike band.
WITH bucketed AS (
  SELECT CASE
           WHEN bikes_available = 0 THEN '0'
           WHEN bikes_available BETWEEN 1 AND 2 THEN '1-2'
           WHEN bikes_available BETWEEN 3 AND 5 THEN '3-5'
           WHEN bikes_available BETWEEN 6 AND 10 THEN '6-10'
           ELSE '11+'
         END AS availability_band,
         CASE
           WHEN bikes_available = 0 THEN 1
           WHEN bikes_available BETWEEN 1 AND 2 THEN 2
           WHEN bikes_available BETWEEN 3 AND 5 THEN 3
           WHEN bikes_available BETWEEN 6 AND 10 THEN 4
           ELSE 5
         END AS band_order
  FROM operational_status
  WHERE is_valid_snapshot = TRUE
)
SELECT availability_band,
       COUNT(*) AS valid_snapshots,
       ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2) AS pct_of_valid_snapshots
FROM bucketed
GROUP BY availability_band, band_order
ORDER BY band_order;
