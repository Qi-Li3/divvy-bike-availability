# Divvy Station Shortage Analysis (MongoDB MCP)

**Source:** `divvy.station_status`, queried only with read-only aggregations through the `divvy-mongodb` MCP server (connection: `preconfigured`). No Python, shell commands, or local CSVs were used to get these results. No database records were modified.

**Filter:** only records with `is_valid_snapshot: true`.

## Time window (UTC)

| Item | Value |
|---|---|
| Latest snapshot in collection | `2026-12-06T08:41:01.258Z` |
| Earliest snapshot in collection | `2026-12-06T07:12:05.966Z` |
| Total documents in collection (all, unfiltered) | 187,650 |
| **Analysis window** | **`2026-12-06T08:26:01.258Z` to `2026-12-06T08:41:01.258Z`** (both ends inclusive) |
| First / last snapshot in window | `08:26:01.701Z` / `08:41:01.258Z` |
| Snapshot batches in window | 16 (about one per minute) |
| Distinct stations with valid snapshots | 1,157 |

**This is a short overnight window.** 08:26–08:41 UTC is 02:26–02:41 a.m. in Chicago (CST, UTC−6). These results describe station inventory in the middle of the night. They do not describe daytime or peak-commute conditions.

**Pipeline 0: find the latest timestamp**
```js
[
  { $group: { _id: null,
      max_ts: { $max: "$snapshot_ts" },
      min_ts: { $min: "$snapshot_ts" },
      total:  { $sum: 1 } } }
]
```
Result: `{ max_ts: 2026-12-06T08:41:01.258Z, min_ts: 2026-12-06T07:12:05.966Z, total: 187650 }`

## 1 & 2. Valid snapshots and shortage share

| Metric | Value |
|---|---|
| Valid station snapshots | **18,055** |
| Shortage snapshots (`shortage_flag = true`) | **4,816** |
| Shortage percentage | **26.67%** |

**Pipeline 1**
```js
[
  { $match: {
      snapshot_ts: { $gte: ISODate("2026-12-06T08:26:01.258Z"),
                     $lte: ISODate("2026-12-06T08:41:01.258Z") },
      is_valid_snapshot: true } },
  { $group: { _id: null,
      valid_snapshots:    { $sum: 1 },
      shortage_snapshots: { $sum: { $cond: [{ $eq: ["$shortage_flag", true] }, 1, 0] } },
      distinct_stations:  { $addToSet: "$station_id" },
      distinct_ts:        { $addToSet: "$snapshot_ts" },
      first_ts: { $min: "$snapshot_ts" },
      last_ts:  { $max: "$snapshot_ts" } } },
  { $project: { _id: 0, valid_snapshots: 1, shortage_snapshots: 1,
      shortage_pct: { $round: [{ $multiply: [{ $divide: ["$shortage_snapshots", "$valid_snapshots"] }, 100] }, 2] },
      station_count:    { $size: "$distinct_stations" },
      snapshot_batches: { $size: "$distinct_ts" },
      first_ts: 1, last_ts: 1 } }
]
```
Result: `{ valid_snapshots: 18055, shortage_snapshots: 4816, shortage_pct: 26.67, station_count: 1157, snapshot_batches: 16, first_ts: 08:26:01.701Z, last_ts: 08:41:01.258Z }`

### What `shortage_flag` means in practice

**Pipeline 1b**
```js
[
  { $match: { /* same window + is_valid_snapshot: true */ } },
  { $group: { _id: "$shortage_flag",
      n: { $sum: 1 },
      min_bikes: { $min: "$bikes_available" },
      max_bikes: { $max: "$bikes_available" },
      min_ratio: { $min: { $cond: [{ $gt: ["$capacity", 0] }, { $divide: ["$bikes_available", "$capacity"] }, null] } },
      max_ratio: { $max: { $cond: [{ $gt: ["$capacity", 0] }, { $divide: ["$bikes_available", "$capacity"] }, null] } } } }
]
```

| shortage_flag | n | bikes_available range | bikes/capacity range |
|---|---|---|---|
| true | 4,816 | 0–2 | 0.00–0.50 |
| false | 13,239 | 3–34 | 0.05–1.00 |

In this window, `shortage_flag` is true exactly when `bikes_available ≤ 2`. It is an absolute threshold, not one relative to capacity.

## 3. Top five stations by shortage rate (at least 10 valid snapshots)

### The tie problem

Breakdown of the 1,148 stations with at least 10 valid snapshots:

| Group | Stations | Avg bikes | Max bikes seen | Avg capacity |
|---|---|---|---|---|
| 100% shortage rate | **300** | 1.24 | 2 | 15.52 |
| Partial shortage (between 0% and 100%) | 10 | 2.29 | 4 | 17.40 |
| 0% shortage rate | 838 | 6.23 | 34 | 15.78 |

In addition, **62 stations had 0 bikes in every snapshot** of the window.

All 300 stations at 100% tie for first place on shortage rate. To pick five, I added severity tie-breakers in this order: **lowest average bikes**, then **largest capacity**, then station name.

### Top five

| # | Station | Valid snapshots | Shortage count | Shortage rate | Avg bikes | Capacity |
|---|---|---|---|---|---|---|
| 1 | Orleans St & Merchandise Mart Plaza | 16 | 16 | 100% | 0.00 | 54 |
| 2 | University Ave & 57th St | 16 | 16 | 100% | 0.00 | 48 |
| 3 | Franklin St & Lake St | 16 | 16 | 100% | 0.00 | 40 |
| 4 | Rush St & Superior St | 16 | 16 | 100% | 0.00 | 36 |
| 5 | Kedzie Ave & Milwaukee Ave | 16 | 16 | 100% | 0.00 | 31 |

These next stations were also at 100% with 0 average bikes:

| Station | Capacity |
|---|---|
| Paulina St & Flournoy St | 31 (tied with #5, ranked below it only by name) |
| State St & Chicago Ave | 30 |
| Wacker Dr & Washington St | 30 |
| Wells St & Madison St | 30 |
| Fairbanks Ct & Erie St | 24 |

If you sort only by shortage rate and then name, the "top 5" becomes 63rd St Beach, 900 W Harrison St, Aberdeen St & Carroll Ave, Ada St & Washington Blvd, and Archer Ave & Wentworth Ave. That order is alphabetical and has no operational meaning.

**Pipeline 3: ranking**
```js
[
  { $match: {
      snapshot_ts: { $gte: ISODate("2026-12-06T08:26:01.258Z"),
                     $lte: ISODate("2026-12-06T08:41:01.258Z") },
      is_valid_snapshot: true } },
  { $group: { _id: "$station_id",
      station_name:    { $first: "$station_name" },
      valid_snapshots: { $sum: 1 },
      shortage_count:  { $sum: { $cond: [{ $eq: ["$shortage_flag", true] }, 1, 0] } },
      avg_bikes:       { $avg: "$bikes_available" },
      capacity:        { $max: "$capacity" } } },
  { $match: { valid_snapshots: { $gte: 10 } } },
  { $addFields: {
      shortage_rate: { $round: [{ $divide: ["$shortage_count", "$valid_snapshots"] }, 4] },
      avg_bikes:     { $round: ["$avg_bikes", 2] } } },
  { $sort: { shortage_rate: -1, avg_bikes: 1, capacity: -1, station_name: 1 } },
  { $limit: 5 }   // run with $limit: 10 to get the extra stations listed above
]
```

**Pipeline 3b: size of the tie**
```js
[
  { $match: { /* same window + is_valid_snapshot: true */ } },
  { $group: { _id: "$station_id",
      valid_snapshots: { $sum: 1 },
      shortage_count:  { $sum: { $cond: ["$shortage_flag", 1, 0] } },
      avg_bikes: { $avg: "$bikes_available" },
      max_bikes: { $max: "$bikes_available" },
      capacity:  { $max: "$capacity" } } },
  { $match: { valid_snapshots: { $gte: 10 } } },
  { $addFields: { rate: { $divide: ["$shortage_count", "$valid_snapshots"] } } },
  { $group: {
      _id: { $cond: [{ $eq: ["$rate", 1] }, "rate_100pct",
             { $cond: [{ $gt: ["$rate", 0] }, "rate_partial", "rate_0"] }] },
      stations: { $sum: 1 },
      avg_bikes: { $avg: "$avg_bikes" },
      max_bikes_seen: { $max: "$max_bikes" },
      avg_capacity: { $avg: "$capacity" } } },
  { $sort: { _id: 1 } }
]
```

**Pipeline 3c: stations empty for the whole window**
```js
[
  { $match: { /* same window + is_valid_snapshot: true */ } },
  { $group: { _id: "$station_id", n: { $sum: 1 }, max_bikes: { $max: "$bikes_available" } } },
  { $match: { n: { $gte: 10 }, max_bikes: 0 } },
  { $count: "stations_empty_entire_window" }
]
```
Result: `{ stations_empty_entire_window: 62 }`

## 4. Recommendations for the rebalancing team

About a quarter of valid snapshots show 2 or fewer bikes. Shortages are also persistent: 300 of the 310 stations with any shortage were short in every snapshot. During this overnight window, low inventory is spread across the network and stays put. It is not a set of brief dips.

1. **Overnight restocking:** Use the low-demand overnight hours to restock the 62 stations that were empty all window before the morning commute. Start with high-capacity downtown and Loop docks: Merchandise Mart, Franklin & Lake, Wacker & Washington, Wells & Madison, Rush & Superior, State & Chicago. University Ave & 57th St (Hyde Park) is also on that list.
2. **Where to take bikes from:** Pull from the 838 stations with no shortage, especially ones near full, and move bikes to the nearest empty clusters.
3. **Ranking with demand:** Rank dispatch by a measure that includes demand, such as expected morning departures from trip data combined with time spent at 0 bikes. Shortage rate alone leaves 300 stations tied. Re-run this check at intervals to confirm restocked stations stay supplied.

## Limitations

- **Short overnight window.** The window is 15 minutes and 16 snapshot batches, taken around 2:30 a.m. Chicago time. Overnight inventory reflects where bikes ended up after the evening, not shortages riders actually felt. Few people try to rent at this hour, so a station with no bikes now may not be underserved. These results should not be generalized to daytime, peak hours, weekdays versus weekends, or other dates.
- **Capacity is only a ranking heuristic.** I used capacity to break ties among the 300 stations at 100%. It says how many bikes a station can hold. It does not measure demand. A large empty dock is not necessarily where riders need bikes most. Real priorities should come from trip demand data (for example, morning departures per station).
- **Ties make any "top 5" fragile.** All 300 stations at 100% are equal on the requested metric. A different reasonable tie-breaker would produce a different top five.
- **Absolute shortage threshold.** `shortage_flag` behaves as `bikes_available ≤ 2` no matter the station size. That over-flags small stations relative to large ones, and a 2-bike station at 50% fill can still count as a shortage.
- **Bikes vs. e-bikes.** The analysis uses `bikes_available` as stored. It does not separate classic bikes from e-bikes, or e-bikes with low charge.
- **Validity filter.** Records with `is_valid_snapshot: false` were left out. This analysis does not check how that flag is computed, such as how it handles stale reports or stations that are not installed or not renting.
- **Snapshot time.** Results are a snapshot of the database as queried. Because the window is tied to the latest timestamp, re-running after new data arrives will select a different window.
- **`station_name` via `$first`.** If a station's name changed during the window, only one name is shown.
