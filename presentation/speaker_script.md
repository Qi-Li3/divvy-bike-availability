# Divvy Final Presentation — Revised Speaker Notes

Text in square brackets is an action cue, not spoken.

## Slide 1 — Introduction

Hi everyone, I'm Qi. My project is about Divvy, Chicago's bike-sharing system.

Imagine you're on the Divvy operations team. You have a limited number of trucks, so how do you decide which stations to check first?

That's the question I wanted to answer. Instead of predicting future shortages, I built a system that combines live bike availability with historical ride data to help the team decide where and when to take a closer look.

## Slide 2 — Data Sources

I used two public data sources. The first is Divvy's trip history. I downloaded twelve monthly files, which gave me about 1.23 gigabytes of raw CSV data and 6.17 million rides after cleaning.

The second is the GBFS feed, which tells me how many bikes are available at each location. I set up a collector to pull it every minute. Over about 26 and a half hours, I captured 1,578 snapshots, with over 99 percent minute coverage.

So I have historical context as well as an actual streaming feed, which meets the course's big-data requirement. I'm using the public data for this course without redistributing the raw files.

## Slide 3 — Architecture

Here's how everything fits together. Starting from the left, Cloud Scheduler triggers Cloud Run to collect the live feed, and a separate Python script downloads the trip files. Both go into the Bronze layer in GCS.

Spark handles the processing. I used a Dataproc cluster with two workers, running a streaming job for station status and a batch job for trips.

I save the cleaned history as Parquet and query it with DuckDB. For interactive queries, MongoDB Atlas keeps station metadata and the last 90 minutes of status records. That helps me stay within the free tier. Finally, Claude connects to Atlas through a read-only MCP server.

So the four course tools each have a different job.

## Slide 4 — Data Model

One challenge I ran into was joining the two data sources. I have one record per station, one per station per poll, and one per ride.

I originally expected the station IDs to match across the two feeds, but a direct join actually returned zero matches. It turns out the trip data uses station codes, while GBFS uses different identifiers.

I solved this using the GBFS short_name field, which gave me 1,184 mappings. That allows me to compare historical departures and recent availability for the same station and hour.

## Slide 5 — Historical EDA

Before looking at shortages, I explored the historical data. The first thing that stands out here is seasonality. July has more than six times as many rides as January. So a yearly average might not represent December very well.

I also found that the median ride lasts about nine minutes, but over 5,300 rides last more than 24 hours. I flagged those as outliers. About 21 percent of rides are missing a start station ID, so I kept them for overall analysis, but not station-level joins. I also removed duplicate ride IDs and nonpositive durations.

## Slide 6 — Freshness and Scope

This next finding actually changed how I approached the analysis.

Of the 2,085 locations in the feed, 901 don't have a station code. Many are public racks with very small capacities. If a rack can only hold two bikes, even a full rack would be flagged by my shortage threshold.

And look at the difference in freshness: every uncoded report was stale during this window, compared with just over four percent for coded locations.

So I kept all the data, but restricted my operational queries to coded locations with valid, fresh readings. It's a useful metadata-based filter, not a verified physical-versus-virtual classification.

## Slide 7 — Shortage Findings

Now, what did I actually find? I define a shortage as having two bikes or fewer. If you add up the first two bars, that's about 26 and a half percent of valid operational readings. So roughly one in four readings showed low inventory, not one in four riders unable to rent a bike.

156 stations were low on bikes in every valid reading, and seven were always empty. The three examples on the right are tied on the main ranking criteria.

I also used a SQL window function to identify 5,774 observed shortage episodes across 491 stations. Reporting gaps can split an episode, so operators should verify these readings before taking action.

## Slide 8 — Hourly Patterns

So that's where shortages were happening. What about when?

Here I'm grouping the readings by Chicago local time. Noon has the highest shortage rate, at about 28 percent, and 10 PM has the lowest, at about 25.4 percent. The difference is only around 2.6 percentage points.

One thing to keep in mind is that the data mainly covers one Sunday. A few overnight hours appear twice. So noon is the peak I observed, not necessarily the peak on a typical day.

## Slide 9 — Historical Departures

I was also curious whether historically busy stations were more likely to run low on bikes.

I joined historical departures and shortage rates by station and hour, keeping groups with at least ten valid readings. That gave me 27,400 comparisons across 1,156 stations.

As you can see, there's no clear linear trend. The correlation is almost zero. But that doesn't mean demand is irrelevant. I'm comparing a yearly average with roughly one day of availability data, and completed rides don't capture unmet demand.

So I'd use live inventory as the main signal and historical rides as context.

## Slide 10 — Recovery and Performance

I also tested what happens if the processing stops. The collector kept running while Spark was stopped. When I restarted Spark, it picked up from the same checkpoint.

You can see the large recovery batches on the left, then the much smaller batches once it caught up. It processed another 2.83 million records, with all 1,526 target snapshots accounted for and no duplicate station-time keys. I excluded the last uncommitted batch locally.

The first recovery batch processed about 1,320 records per second. That's just for that batch. DuckDB completed all eight queries and exported the results in about 18 seconds, and EDA took another six.

## Slide 11 — Validation and Demo

Before the demo, I want to quickly show how I checked my results. First, I compared three raw snapshots with Silver, and all 6,255 records matched on the tested fields. Then DuckDB and MongoDB returned exactly the same shortage counts. Finally, I independently checked Claude's analysis, and all eleven checks passed. These last two checks used earlier, fixed windows and the original validity filter.

Now let me show you the system in practice.

[DEMO 1 — Terminal 1: show Scheduler configuration and the latest GCS JSON using the tested download-and-parse commands.]
Here you can see the collector runs every minute. These are the latest snapshots in GCS. This one shows when it was collected and how many bikes and docks are available at a sample station. It's all automated.

[DEMO 2 — Show sql/02_shortage_by_hour.sql; run python /tmp/divvy_demo_q2.py.]
Next, I'll run the hourly shortage query on the Silver data. We're working with over 3.29 million records. And there we go: noon comes out on top at about 28 percent, just like in the chart.

[DEMO 3 — Show outputs/sql_mql_crosscheck.json and the two saved validation flags.]
These are the saved cross-checks. Both database systems returned exactly the same numbers, and the integrity and AI validation checks passed as well.

[DEMO 4 — Terminal 2: submit the tested read-only MCP prompt. Never show credentials.]
For the AI part, I can ask Claude a question in plain English, and it queries MongoDB directly through MCP.

[After results appear.]
Claude found 2,085 locations, and 653 have a capacity of two or fewer. That lines up with our EDA. The status collection is empty because Spark is stopped and MongoDB only keeps 90 minutes of status data. The complete processed history is still in GCS.

[Terminal 1: show head -60 outputs/claude_mcp_analysis.md.]
Here's an earlier shortage analysis Claude ran while Spark was active. I verified the results independently in DuckDB, rather than just trusting the AI.

[Return to slide 12.]
So that's a quick look at the system. Let me wrap up with my recommendations.

## Slide 12 — Conclusion

So, what would I recommend to Divvy's operations team?

First, check the stations that are consistently empty or low on bikes, and make sure the data is fresh. Second, keep monitoring the hourly patterns to see whether the noon peak holds up. And third, use historical trips for context, but focus on live inventory.

What I've built is a working monitoring system, not a proven dispatch policy. The next step would be to collect more days of data and test whether these recommendations actually improve availability.

That's it for my project. Thanks for listening.
