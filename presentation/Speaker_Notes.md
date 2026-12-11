# Divvy — updated recording script

The English script is also embedded in the PowerPoint speaker notes. Bracketed cues are actions, not spoken text. Target: roughly 10–12 minutes including demos; actual time depends on delivery and tool latency.

## Slide 1 — Divvy bike availability monitoring

Hi everyone, I’m Qi. Imagine you’re on Divvy’s operations team and you only have a few trucks available. Which stations should you check first, and when? I built a monitoring system to help answer that question. It combines a real streaming feed with historical inventory and trip data, so we can look beyond a single day.

## Slide 2 — Three sources, three complementary jobs

I used three sources. First, I collected Divvy’s GBFS feed every minute. Spark processed the original 3.29 million rows, and I added another 498 thousand from archived raw snapshots. The second source is CityBikes, which gives me October inventory changes. Finally, I downloaded twelve months of Divvy trips. These sources answer different questions, so I keep them separate rather than treating them as one continuous timeline.

## Slide 3 — A streaming core, plus historical analytics

Here’s the architecture. Cloud Scheduler triggers Cloud Run, and the raw feed goes into GCS. Spark on Dataproc handles streaming station data and batch trips, then writes partitioned Parquet. Atlas keeps recent status documents for interactive queries, and Claude connects through read-only MCP. DuckDB handles the analytical queries. The additional archived GBFS files and CityBikes history go through a separate local DuckDB path, not through Spark.

## Slide 4 — The join key was not what I expected

One challenge was joining the sources. Trip records use station codes, while GBFS uses native IDs. A direct join matched zero IDs, so I used short_name as the bridge and got 1,184 mappings. CityBikes uses native IDs, so I could match it to GBFS directly and verify the locations. I never merge stations just because their names look similar.

## Slide 5 — Trip history is strongly seasonal

Before looking at inventory, I explored the trip data. July has more than six times the rides of January. About 21 percent of rides lack a start station ID, so I exclude those from station joins. I also flagged unusually long rides. The original station-hour comparison had almost zero linear correlation, but that doesn't mean demand is irrelevant. Annual trips and short-term availability measure different things.

## Slide 6 — Measure shortage relative to station size

The fixed rule of two bikes or fewer can be misleading for small racks. I already filtered to coded, fresh GBFS locations, but I also wanted a definition that scales with capacity. So I use ten percent and exclude capacities of two or fewer. On the same original observations, the shortage rate changes from 26.5 to 14.2 percent. The number of stations always flagged falls from 156 to 55. That's a change in definition, not better inventory.

## Slide 7 — From 30 hours to a 30-day analysis

My original December data mainly covered one Sunday. Even after adding 239 snapshots, I only had about 30 hours, with a large gap. To study longer patterns, I added October CityBikes data. It records inventory changes, so counting rows would bias the results. I use LEAD to measure time until the next state, cap that at six hours, and split intervals by local hour. I exclude stale and non-renting states. Coverage is 62 percent; the estimates stay around 16 to 18 percent across the cap choices.

## Slide 8 — Late morning is a risk window—not a daily rule

So when do stations run short? In October, eleven AM has the highest ranked hourly rate, about 23 percent. But it's the peak on only six of the eighteen dates with enough coverage for every ranked hour. Daily rates range from about 12 to 23 percent. I use a fixed panel of 586 well-observed stations here, and I don't rank five or six AM because coverage is too low. This is a pattern to monitor, not a universal schedule.

## Slide 9 — The worst stations change from day to day

I also wanted to know whether a fixed top-twenty list would work every day. I compared twenty-nine consecutive pairs of days using the same 242 stations. The median rank correlation is about 0.54, but only seven of the top twenty carry over on a typical pair of days. There are very few ties at the cutoff. So the general pattern is somewhat stable, but the actual priority list needs frequent updates.

## Slide 10 — October hotspots cluster downtown

Where should the team focus? Most of the top twenty are concentrated downtown. Franklin and Lake is the highest-ranked station, short for about 61 percent of its valid estimated time. But no station meets my strict persistence rule of being high on 80 percent of its well-observed days. So I'd prioritize the downtown area for monitoring, rather than treat any one station as permanently short.

## Slide 11 — December shows more extreme station rankings

This comparison really shows why the extra history matters. For the same 561 stations, October has only five with shortage rates of at least fifty percent. December has ninety-seven. The short window may produce more extreme rates, but season and methodology also differ, so I can't isolate the cause. The cross-month rank correlation is only 0.39. I would not use the December list as a long-term ranking.

## Slide 12 — Checkpoint recovery caught up with the feed

I also tested the streaming pipeline under interruption. The collector kept writing raw files while Spark was stopped. When Spark restarted, it resumed from the checkpoint and recovered 2.83 million rows with no duplicate station-time keys. The first recovery batch ran at around 1,320 records per second. DuckDB completed the original eight queries and export in about 18 seconds.

## Slide 13 — Check the numbers before trusting the AI

Before the demo, I want to show how I checked the numbers. Raw JSON matched Silver for all 6,255 sampled rows. SQL and MongoDB returned the same counts in a fixed hour, and all eleven checks of Claude’s earlier MCP answers passed. The new historical duration calculation also matched an independent pandas calculation. Now let me show the system in practice.

[DEMO 1 — show Scheduler configuration and archived GCS JSON; say it is paused if paused.]
This is the minute-level collection setup and an actual saved snapshot.
[DEMO 2 — run the prepared DuckDB query and the historical ranking summary.]
Here is the original Silver data, using both thresholds. And these are the daily stability results from October.
[DEMO 3 — show archived cross-check JSON and supplemental validation flags.]
The SQL and MongoDB counts agree; the new checks are saved here as well.
[DEMO 4 — ask Claude through read-only MongoDB MCP; show saved verified analysis.]
Claude is querying Atlas, not just reading my slides. If recent status is empty, that’s because of the 90-minute TTL and stopped Spark job. Here is the earlier independently verified shortage analysis.
[Return to the conclusion. See companion recording guide for exact commands.]

## Slide 14 — Use fresh inventory to guide dynamic rebalancing

To wrap up, I'd use the downtown hotspots as an area to watch, then refresh the station priority list using live inventory. The late-morning peak is useful context, but the daily ranking changes enough that a fixed list isn't sufficient. Historical trips provide another layer of context. There are still limitations: October is one month, coverage is partial, and my rules are heuristic. The next step is to test the recommendations in actual operations. Thanks for listening.

