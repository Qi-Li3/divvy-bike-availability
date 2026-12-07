# Divvy Bike Availability Monitoring — recording script

Target: about 10 minutes, including the demo. Use the notes conversationally; do not read the bracketed directions aloud. All final status findings describe the frozen 26.48-hour Silver window.

## Slide 1 — Business problem (0:30)

Hi everyone, I’m Qi. My project is about a practical problem for Divvy’s operations and rebalancing team: which stations are most often low on bikes, and when should operators take a closer look? Rather than build a prediction model, I built a pipeline that combines live availability and historical trips to give operators a descriptive priority list. The goal is to make limited rebalancing resources easier to allocate, subject to field confirmation.

## Slide 2 — Data sources (0:45)

There are two data sources. First, I downloaded twelve monthly trip archives from Divvy’s public system data page. They contain about 6.17 million raw rides and 1.23 gigabytes of CSV. Second, the public GBFS feed provides station metadata and current bike counts. I poll it every minute, preserving each response. The final Silver window spans about 26 and a half hours, with 1,578 distinct snapshots and 99.25 percent minute coverage. The streaming feed satisfies the course’s big-data rule. I use the data for non-commercial analysis and do not redistribute the raw datasets.

## Slide 3 — Architecture (0:55)

Here’s the end-to-end architecture. Cloud Scheduler triggers Cloud Run to collect the live feed, and a Python downloader brings in the trip history. Both land in GCS Bronze. Spark runs a streaming job for availability and a batch job for trips. I used a Dataproc cluster with a master and two workers to process the growing feed in parallel. Cleaned Parquet files go to Silver for historical analysis; MongoDB Atlas holds the station dimension and a rolling 90-minute status window for interactive access. DuckDB reads the staged Parquet files directly and exports Gold tables and figures. Claude uses a read-only MongoDB MCP server to run aggregations. This separates the long-term analytical workload from the recent operational workload, while keeping the database small enough for the free tier.

## Slide 4 — Data model and join (0:40)

The data model has three grains: one row per station, one row per station per poll, and one row per ride. The first join enriches status records with station metadata. A second join was more challenging: the trip IDs use codes like CHI00735, while GBFS uses UUIDs or numeric strings. A direct join matched zero IDs. I fixed this using the GBFS short_name field, creating 1,184 unique mapping rows in DuckDB. The station-hour comparison then joins historical departures to recent availability at the same local hour.

## Slide 5 — Historical EDA (0:40)

The historical data is strongly seasonal: July has over six times January’s trip volume. That is why I used a full year rather than a single month, but it also means the annual average is not necessarily a good proxy for current December demand. The median ride is about nine minutes, and over 5,300 rides exceed 24 hours. I flag those as outliers rather than automatically discard them. About 21 percent of rides lack a start station ID, so they remain in overall trip analysis but cannot enter station-level demand joins. Duplicate ride IDs and nonpositive durations were removed.

## Slide 6 — Operational scope EDA (0:45)

One of the most important findings came from station metadata. The feed has 2,085 locations, but only 1,184 have a station code. Most uncoded locations are public racks, with median capacity of only two bikes. A fixed two-bike shortage threshold would be misleading for these locations. In the final window, every uncoded observation was stale, compared with just 4.24 percent of coded observations. I preserve all observations for quality analysis and use coded locations for operational queries. This is a metadata-based proxy, not a verified classification of physical versus virtual stations. Valid observations also require an installed, renting station, a usable bike count and a fresh report.

## Slide 7 — Shortage findings (0:55)

Across 1,787,782 valid operational observations, 474,032 have zero to two bikes, or 26.52%. This is an observation-level rate, not the percentage of riders who could not rent a bike. There are 156 stations tied at a 100 percent shortage rate, and 7 were empty in every valid observation. These three examples tie on the substantive ranking criteria; the ID is only a deterministic final tie-breaker. Q1 also uses empty rate, average bikes and capacity to order candidates. Q3 uses a window function to identify episode starts: 5,774 observed episodes across 491 stations. Gaps in fresh reports can split an episode, so these are not exact counts of physical events. Operators should verify persistent empty readings before dispatching a truck.

## Slide 8 — Hourly shortage (0:35)

Next, I grouped the shortage indicator by Chicago local hour. The highest observed rate is 28.01 percent at noon, compared with 25.38 percent at 10 PM. The spread is only about 2.6 percentage points. Importantly, this window mainly covers one Sunday, and a few overnight hours appear twice. It gives a useful snapshot of when to investigate, but it does not establish a recurring daily pattern or a weekday commuting peak.

## Slide 9 — Historical usage vs shortage (0:40)

I also joined average historical departures with shortage rate at station-hour grain, requiring at least ten valid observations per group. This produced 27,400 comparisons across 1,156 stations. The Pearson correlation is around negative 0.023, which is essentially no observed linear association here. That does not mean demand never affects shortages. Departures measure actual usage, not unmet demand, and empty stations can suppress departures. The time periods are also mismatched. The practical implication is that the priority list should use fresh inventory directly, with historical usage as supporting context rather than as a standalone predictor.

## Slide 10 — Recovery and performance (0:45)

To test recovery, I stopped the cluster while the collector continued writing raw data. When I restarted the same job, Spark resumed at batch 35, processed 2.83 million additional rows, and eventually returned to one snapshot per batch. Every one of the 1,526 target snapshots was present, with zero duplicate station-time keys. I excluded one uncommitted batch locally before running the analysis. The first recovery batch processed 62,550 records in about 47 seconds, roughly 1,320 per second for that batch only. DuckDB ran eight queries and generated outputs in 18 seconds, and EDA took another six seconds. Partitioned Parquet, the metadata broadcast join and Atlas’s bounded retention support those workloads.

## Slide 11 — Validation and demo (2:30 (including ~1:45 demo))

I validated three layers independently. First, Python recalculated the rules from raw JSON for three snapshots, matching all 6,255 Silver records on the tested fields. Second, SQL and MongoDB MQL returned exactly the same valid and shortage counts in a fixed hour. Third, I reproduced Claude’s original read-only MCP output from archived Parquet, and all eleven checks matched, including its top-five ranking. These checks use their original early windows, not the final operational dataset.

[Switch to Cloud Shell and run the prepared demo commands in speaker_script.md. Show a recent Bronze object; run the original Q2 SQL over the frozen Silver data and show the results. Display the recovery and validation JSONs. Then ask Claude MCP to count station metadata documents and recent status documents. The status count may be zero because Spark is stopped and the TTL expires data; explain this, and show the archived validated MCP result. Never expose connection strings.]

## Slide 12 — Conclusions (0:35)

To wrap up, I would recommend using the fresh inventory data to build a candidate list for rebalancing review, checking the tied stations and their data coverage first. I would monitor the observed noon peak, but collect more days before treating it as a pattern. Historical rides provide useful context, but they cannot replace current availability. The system demonstrates a working streaming and analytical pipeline with independently checked results. The next step for real operations would be longer observation and field validation of the prioritization rule. Thank you.

## Demo preparation (before recording)

Keep Dataproc stopped unless you explicitly choose to demonstrate new streaming data. The existing recovery evidence is sufficient to demonstrate past operation; the live collector and read-only MCP metadata query are live demos. In Atlas allowlist the current Cloud Shell client IP as necessary. In Cloud Shell, set the read-only URI without echoing it (see `mcp/README.md`), start Claude from the repository, approve the MCP server, and confirm `/mcp`. Never reveal the URI, token or password. Rehearse this before recording. Do not restage or overwrite the frozen final outputs.

### A. Show live collection (Cloud Shell, ~20 s)
```bash
cd ~/divvy-bike-availability
export BUCKET=qili2-scalable-data-2026-divvy-qi-20261205
gcloud scheduler jobs describe divvy-poll --location=us-central1 --format="yaml(state,lastAttemptTime)"
gcloud storage ls --recursive "gs://${BUCKET}/bronze/gbfs/station_status/" | grep "\.json$" | sort | tail -3
```
Say: the collector writes raw minute-level snapshots independently of the Spark cluster.

### B. Run original Q2 SQL on frozen Silver (~25 s)
```bash
python - <<'PY'
import duckdb, json
from pathlib import Path
con = duckdb.connect()
con.execute("SET TimeZone='UTC'")
root = Path("local_data/silver/station_status")
assert {p.name for p in root.glob("batch_id=*")} == {f"batch_id={i}" for i in range(91)}
con.execute("CREATE VIEW station_status AS SELECT * FROM read_parquet('local_data/silver/station_status/**/*.parquet', hive_partitioning=true, union_by_name=true)")
metadata = json.loads(Path("local_data/station_information.json").read_text())
codes = [(str(s["station_id"]),) for s in metadata["feed"]["data"]["stations"] if s.get("short_name")]
con.execute("CREATE TABLE coded(station_id VARCHAR PRIMARY KEY)")
con.executemany("INSERT INTO coded VALUES (?)", codes)
con.execute("CREATE VIEW operational_status AS SELECT s.* FROM station_status s JOIN coded c USING(station_id)")
q2 = con.execute(Path("sql/02_shortage_by_hour.sql").read_text()).df()
print(q2.sort_values("shortage_rate", ascending=False).head(5).to_string(index=False))
PY
```
Say: this is the original Q2 SQL running over the frozen, committed Silver Parquet, not a new ingestion run. Noon is the peak in this captured window. If Cloud Shell temporary data has expired, restage before recording, isolate the original committed batches 0–90, and rerun the integrity check; alternatively show the saved Q2 output and label it as archived.

### C. Show recovery and numerical checks (~20 s)
```bash
cat outputs/sql_mql_crosscheck.json
python - <<'PY'
import json
for name in ["final_data_integrity", "claude_mcp_validation"]:
    d=json.load(open(f"outputs/{name}.json"))
    print(name, "all_checks_passed:", d["all_checks_passed"])
PY
```
Open `outputs/streaming_recovery_metrics.json` if time permits.

### D. Claude MCP live read-only demo (~40 s)
Use the prepared Claude Code terminal. Paste:
```text
Use only the read-only MongoDB MCP tools. In database divvy, count the documents in stations and station_status. Report the counts, and if status documents exist, report the latest snapshot timestamp in UTC. Do not modify anything or use local files. If station_status is empty, say so explicitly.
```
The live status collection may be empty because the 90-minute TTL expired after Spark was stopped. The stations collection is not subject to that TTL. Do not claim this live result equals the earlier validation. Show `outputs/claude_mcp_analysis.md` and `outputs/claude_mcp_validation.json` as archived evidence of the verified 15-minute numerical analysis. If the MCP call takes longer than expected, show the evidence and explain the connection/TTL limitation honestly.

### Recording finish
Return to slide 12. Show the repository README briefly if time permits. Do not run cleanup until the recording and all submissions are verified.
