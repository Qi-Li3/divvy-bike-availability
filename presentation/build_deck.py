"""Rebuild the final slides from verified project outputs; run from repo root.
Usage: python presentation/build_deck.py
"""
from pathlib import Path
from io import BytesIO
import json
import pandas as pd
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib.ticker import PercentFormatter
from pptx import Presentation
from pptx.util import Inches, Pt
from pptx.dml.color import RGBColor
from pptx.enum.shapes import MSO_SHAPE, MSO_CONNECTOR
from pptx.enum.text import PP_ALIGN, MSO_ANCHOR
from pptx.enum.dml import MSO_THEME_COLOR
ROOT=Path(__file__).resolve().parents[1]; O=ROOT/'outputs'; P=ROOT/'presentation'
def j(n): return json.loads((O/(n+'.json')).read_text())
def c(n): return pd.read_csv(O/(n+'.csv'),dtype={'station_id':str})
m=j('metrics'); e=j('eda_summary'); integrity=j('final_data_integrity'); recovery=j('streaming_recovery_metrics'); runtime=j('analysis_runtime'); cross=j('sql_mql_crosscheck'); ai=j('claude_mcp_validation'); bronze=j('bronze_silver_validation')
rank=c('01_station_shortage_rank'); hourly=c('02_shortage_by_hour'); episodes=c('03_shortage_episodes'); demand=c('05_demand_vs_shortage'); av=c('08_availability_distribution'); scope=c('eda_scope_comparison'); month=c('eda_monthly_trip_volume'); duration=c('eda_trip_duration'); profile=c('eda_station_metadata')
assert integrity['all_checks_passed'] and ai['all_checks_passed'] and bronze['all_checks_passed'] and cross['counts_match'] and e['eda_consistency_checks_passed']
assert hourly.valid_snapshots.sum()==m['operational_valid_snapshots']==av.valid_snapshots.sum()
assert hourly.shortage_snapshots.sum()==m['operational_shortage_snapshots']
assert demand.valid_snapshots.min()>=10
N=int(m['trip_rows']); S=int(m['station_status_rows']); valid=int(m['operational_valid_snapshots']); low=int(m['operational_shortage_snapshots']); rate=low/valid; coded=int(m['operational_scope_station_count']); nloc=integrity['distinct_stations']; ties=rank[rank.shortage_rate==1]; empty=ties[ties.empty_rate==1]; hrs=integrity['coverage_hours']; cov=e['processed_snapshot_coverage']; pct=cov['observed_minutes']/cov['expected_minutes']*100; r=demand.avg_daily_departures.corr(demand.shortage_rate); ep=int(episodes.shortage_episodes.sum()); peak=hourly.loc[hourly.shortage_rate.idxmax()]; trough=hourly.loc[hourly.shortage_rate.idxmin()]
NAVY='142D40'; TEAL='007E80'; INK='1E3444'; MUTED='526574'; BG='F5F8F8'; WHITE='FFFFFF'; LINE='D8E4E6'; AMBER='BA5B24'; PALE='E7F4F2'; BLUE='4E759B'
prs=Presentation(); prs.slide_width=Inches(13.333); prs.slide_height=Inches(7.5); notes=[]
def rgb(v): return RGBColor.from_string(v)
def text(s,t,x,y,w,h,sz=18,color=INK,bold=False,align=None):
    sh=s.shapes.add_textbox(Inches(x), Inches(y), Inches(w), Inches(h)); tf=sh.text_frame; tf.clear(); tf.word_wrap=True
    tf.margin_left=tf.margin_right=Inches(.02); tf.margin_top=tf.margin_bottom=Inches(.01)
    for i,line in enumerate(str(t).split('\n')):
        p=tf.paragraphs[0] if i==0 else tf.add_paragraph(); p.text=line; p.font.name='Aptos'; p.font.size=Pt(sz); p.font.bold=bold; p.font.color.rgb=rgb(color); p.space_after=Pt(3)
        if align is not None: p.alignment=align
    return sh
def box(s,x,y,w,h,fill=WHITE,border=None):
    sh=s.shapes.add_shape(MSO_SHAPE.RECTANGLE, Inches(x), Inches(y), Inches(w), Inches(h)); sh.fill.solid(); sh.fill.fore_color.rgb=rgb(fill); sh.line.fill.background() if not border else None
    if border: sh.line.color.rgb=rgb(border); sh.line.width=Pt(.8)
    return sh
def line(s,x,y,x2,y2,color=LINE,width=1.3):
    sh=s.shapes.add_connector(MSO_CONNECTOR.STRAIGHT, Inches(x), Inches(y), Inches(x2), Inches(y2)); sh.line.color.rgb=rgb(color); sh.line.width=Pt(width); return sh
def arrow(s,x,y,w=.35,h=.25):
    sh=s.shapes.add_shape(MSO_SHAPE.RIGHT_ARROW, Inches(x), Inches(y), Inches(w), Inches(h)); sh.fill.solid(); sh.fill.fore_color.rgb=rgb(TEAL); sh.line.fill.background()
def slide(k,title,subtitle,source):
    s=prs.slides.add_slide(prs.slide_layouts[6]); s.background.fill.solid(); s.background.fill.fore_color.rgb=rgb(BG)
    box(s,0,0,13.333,.12,TEAL); text(s,k.upper(),.55,.32,12,.3,11,TEAL,True); text(s,title,.55,.67,12.25,.72,31,NAVY,True); text(s,subtitle,.57,1.43,12.2,.5,15,MUTED)
    line(s,.55,7.04,12.78,7.04); text(s,source,.57,7.13,11.5,.24,9,MUTED); text(s,f'{len(prs.slides):02}',12.2,7.09,.55,.3,11,TEAL,True,PP_ALIGN.RIGHT); return s
def note(s,title,timing,body):
    s.notes_slide.notes_text_frame.text=body; notes.append((title,timing,body))
def stat(s,x,y,w,h,value,label,desc='',accent=TEAL):
    box(s,x,y,w,h,WHITE,LINE); box(s,x,y,.065,h,accent); text(s,value,x+.2,y+.13,w-.36,.62,32,accent,True); text(s,label,x+.2,y+.82,w-.36,.42,16,NAVY,True)
    if desc: text(s,desc,x+.2,y+1.27,w-.36,h-1.3,13,MUTED)
def panel(s,x,y,w,h,title,body,fill=WHITE):
    box(s,x,y,w,h,fill,LINE); text(s,title,x+.18,y+.16,w-.36,.44,18,NAVY,True); text(s,body,x+.18,y+.7,w-.36,h-.76,15,INK)
def pic(s,fig,x,y,w,h):
    bio=BytesIO(); fig.savefig(bio,format='png',dpi=180,facecolor='white'); plt.close(fig); bio.seek(0); s.shapes.add_picture(bio,Inches(x),Inches(y),Inches(w),Inches(h))
def axstyle(ax):
    ax.spines[['top','right']].set_visible(False); ax.spines[['left','bottom']].set_color('#'+LINE); ax.tick_params(colors='#'+MUTED,labelsize=9); ax.grid(axis='y',alpha=.17); ax.set_axisbelow(True)
plt.rcParams.update({'font.family':'DejaVu Sans','axes.labelcolor':'#'+INK,'axes.titlesize':12,'axes.titleweight':'bold'})
# 1
s=prs.slides.add_slide(prs.slide_layouts[6]); s.background.fill.solid(); s.background.fill.fore_color.rgb=rgb(NAVY)
box(s,.6,.65,.12,5.8,TEAL); text(s,'ADSP 32030  /  FINAL PROJECT',.95,.65,11,.35,15,'8DDAD5',True); text(s,'Divvy bike availability\nmonitoring',.95,1.25,11.7,1.9,46,WHITE,True); text(s,'Which stations need a closer look, and when?',.98,3.32,11.6,.6,26,'CDE5E8'); text(s,'Qi Li  |  December 2026',.98,4.13,11,.45,18,WHITE)
for x,v,l in [(1.0,f'{N/1e6:.2f}M','historical rides'),(5.05,f'{S/1e6:.2f}M','station observations'),(9.1,f'{hrs:.2f} h','live-feed window')]:
    box(s,x,5.23,3.68,1.28,'244658'); text(s,v,x+.16,5.38,3.35,.58,32,'8DDAD5',True); text(s,l,x+.16,5.99,3.35,.35,15,WHITE)
note(s,'Business problem','0:30','Hi everyone, I’m Qi. My project is about a practical problem for Divvy’s operations and rebalancing team: which stations are most often low on bikes, and when should operators take a closer look? Rather than build a prediction model, I built a pipeline that combines live availability and historical trips to give operators a descriptive priority list. The goal is to make limited rebalancing resources easier to allocate, subject to field confirmation.')
# 2
s=slide('01 / Data sources','Two public sources, different time scales','A minute-level stream plus twelve monthly trip archives.','Sources: Divvy System Data; official GBFS directory; metrics.json; final_data_integrity.json')
stat(s,.6,2.05,3.93,1.9,f'{N:,}','Cleaned rides','Oct 2025–Sep 2026 • 16 columns')
stat(s,4.7,2.05,3.93,1.9,f'{nloc:,}','Locations per poll','1,578 polls • 20 Silver columns')
stat(s,8.8,2.05,3.93,1.9,f'{pct:.2f}%','Minute coverage','1,578 of 1,590 minute slots')
panel(s,.6,4.25,6.0,2.43,'Historical trip files','Monthly ZIP/CSV downloads · 1.23 GB raw CSV\n6,171,785 raw rides; 64 removed during cleaning\nStation IDs and timestamps need harmonization')
panel(s,6.75,4.25,5.98,2.43,'GBFS station_status + station_information','Public JSON · Cloud Scheduler polls each minute\nMetadata refreshed at most daily\nReport age, missing station type and differing IDs',PALE)
note(s,'Data sources','0:45','There are two data sources. First, I downloaded twelve monthly trip archives from Divvy’s public system data page. They contain about 6.17 million raw rides and 1.23 gigabytes of CSV. Second, the public GBFS feed provides station metadata and current bike counts. I poll it every minute, preserving each response. The final Silver window spans about 26 and a half hours, with 1,578 distinct snapshots and 99.25 percent minute coverage. The streaming feed satisfies the course’s big-data rule. I use the data for non-commercial analysis and do not redistribute the raw datasets.')
# 3
s=slide('02 / Architecture','One pipeline, four course tools','Spark transforms; Atlas serves recent documents; DuckDB analyzes history; Claude queries Atlas.','Source: collector/, spark/, infra/, analysis/, .mcp.json; README §3, §5–6')
# stage boxes and arrows
for x,t in [(.6,'INGEST'),(3.3,'BRONZE'),(5.28,'TRANSFORM'),(7.78,'SILVER / SERVE'),(10.37,'QUERY / GOLD')]: text(s,t,x,2.0,2.4,.29,11,TEAL,True)
def node(x,y,w,h,head,body,fill=WHITE):
    box(s,x,y,w,h,fill,LINE); text(s,head,x+.12,y+.1,w-.24,.54,16,NAVY,True); text(s,body,x+.12,y+.68,w-.24,h-.69,12,MUTED)
node(.6,2.46,2.3,1.48,'GBFS collector','Scheduler → Cloud Run\n1 poll/minute')
node(.6,4.25,2.3,1.48,'Trip downloader','12 ZIP/CSV archives')
node(3.28,3.15,1.65,1.65,'GCS Bronze','Raw JSON + CSV')
node(5.28,3.15,2.1,1.65,'Spark on Dataproc','Streaming + batch',PALE)
node(7.78,2.46,2.18,1.48,'GCS Silver','Partitioned Parquet')
node(7.78,4.25,2.18,1.48,'MongoDB Atlas','Stations + 90-min status',PALE)
node(10.37,2.46,2.37,1.48,'DuckDB SQL','8 queries → CSV + charts',PALE)
node(10.37,4.25,2.37,1.48,'Claude + MCP','Read-only aggregation',PALE)
for a,b,y in [(2.9,3.28,3.2),(2.9,3.28,4.49),(4.93,5.28,3.85),(7.38,7.78,3.2),(7.38,7.78,4.49),(9.96,10.37,3.2),(9.96,10.37,4.99)]: arrow(s,a+.015,y-.11,b-a-.03,.22)
text(s,'GCS checkpoint • deterministic batch paths • MongoDB upserts • read-only MCP',.65,6.16,12,.55,18,TEAL,True)
note(s,'Architecture','0:55','Here’s the end-to-end architecture. Cloud Scheduler triggers Cloud Run to collect the live feed, and a Python downloader brings in the trip history. Both land in GCS Bronze. Spark runs a streaming job for availability and a batch job for trips. I used a Dataproc cluster with a master and two workers to process the growing feed in parallel. Cleaned Parquet files go to Silver for historical analysis; MongoDB Atlas holds the station dimension and a rolling 90-minute status window for interactive access. DuckDB reads the staged Parquet files directly and exports Gold tables and figures. Claude uses a read-only MongoDB MCP server to run aggregations. This separates the long-term analytical workload from the recent operational workload, while keeping the database small enough for the free tier.')
# 4
s=slide('03 / Data model','The join key was not what I expected','GBFS IDs and historical trip IDs are different identifiers.','Sources: sql/05_demand_vs_shortage.sql; analysis/run_queries.py; README §4')
node(.65,2.15,3.7,1.46,'Station metadata','GBFS station_id • short_name • capacity',PALE)
node(4.8,2.15,3.7,1.46,'Station status','Key: station_id + snapshot_ts\nOne station per collected poll')
node(8.95,2.15,3.7,1.46,'Trip history','Key: ride_id\nOne row per completed ride')
arrow(s,4.4,2.72,.34,.24); line(s,.68,3.91,12.65,3.91)
text(s,'Cross-source join in DuckDB',.67,4.15,12,.43,21,NAVY,True)
for x,head,body in [(.65,'Trip start_station_id','e.g. CHI00735'),(4.8,'GBFS short_name','1,184 unique mapping rows'),(8.95,'GBFS station_id','UUID or numeric string')]: node(x,4.85,3.7,1.33,head,body,PALE)
arrow(s,4.4,5.35,.34,.24); arrow(s,8.55,5.35,.34,.24); text(s,'Direct join matched zero IDs; the mapping enables station-hour comparisons.',.67,6.44,12,.42,17,TEAL,True)
note(s,'Data model and join','0:40','The data model has three grains: one row per station, one row per station per poll, and one row per ride. The first join enriches status records with station metadata. A second join was more challenging: the trip IDs use codes like CHI00735, while GBFS uses UUIDs or numeric strings. A direct join matched zero IDs. I fixed this using the GBFS short_name field, creating 1,184 unique mapping rows in DuckDB. The station-hour comparison then joins historical departures to recent availability at the same local hour.')
# 5
s=slide('04 / EDA','Historical data has strong seasonality','The twelve-month baseline is informative, but not a December forecast.','Sources: eda_monthly_trip_volume.csv; eda_trip_duration.csv; eda_summary.json; metrics.json')
mm=month[month.month!='2025-09']; fig,ax=plt.subplots(figsize=(7.7,3.25)); ax.bar(mm.month.str[2:],mm.trips/1e6,color=['#'+(AMBER if k in ['2026-01','2026-07'] else TEAL) for k in mm.month]); ax.set_ylabel('Trips (millions)'); ax.tick_params(axis='x',rotation=40); axstyle(ax); fig.tight_layout(); pic(s,fig,.63,2.02,7.7,3.25)
text(s,'71 boundary rides from Sep 2025 excluded from the chart.',.68,5.35,7.5,.38,11,MUTED)
stat(s,8.55,2.02,4.12,1.7,'6.31×','July vs January trip volume')
stat(s,8.55,3.9,4.12,1.7,'9.22 min','Median ride duration','P95: 37.53 min; P99: 81.5 min')
box(s,.65,5.87,12, .8,PALE); text(s,'20.89% missing start IDs  →  exclude from station joins     |     5,342 rides >24 h  →  flag outliers',.82,6.07,11.7,.42,16,INK,True)
note(s,'Historical EDA','0:40','The historical data is strongly seasonal: July has over six times January’s trip volume. That is why I used a full year rather than a single month, but it also means the annual average is not necessarily a good proxy for current December demand. The median ride is about nine minutes, and over 5,300 rides exceed 24 hours. I flag those as outliers rather than automatically discard them. About 21 percent of rides lack a start station ID, so they remain in overall trip analysis but cannot enter station-level demand joins. Duplicate ride IDs and nonpositive durations were removed.')
# 6
s=slide('05 / EDA → Design','Freshness and station type matter','Every observation from the 901 uncoded locations was stale in this window.','Sources: eda_station_metadata.csv; eda_scope_comparison.csv; metrics.json; README §4')
fig,ax=plt.subplots(figsize=(6.35,3.45)); sr=scope.stale_snapshots/scope.snapshots*100; bars=ax.bar(['Coded\n1,184 locations','Uncoded\n901 locations'],sr,color=['#'+TEAL,'#'+AMBER],width=.56); ax.set_ylim(0,110); ax.set_ylabel('Stale reports (%)'); ax.bar_label(bars,labels=[f'{v:.2f}%' for v in sr],padding=3,fontsize=13,fontweight='bold'); axstyle(ax); fig.tight_layout(); pic(s,fig,.65,2.13,6.3,3.45)
panel(s,7.18,2.13,5.5,1.8,'Why the groups differ','Median capacity: 15 coded vs 2 uncoded\n653 uncoded locations have capacity ≤ 2')
panel(s,7.18,4.13,5.5,1.8,'Decision','Keep every location in Bronze/Silver; restrict operational SQL to coded locations.',PALE)
text(s,'Validity: installed + renting + nonnegative bikes + report age ≤ 5 min (allow 60 s clock skew).',.67,6.23,12,.47,15,TEAL,True)
note(s,'Operational scope EDA','0:45','One of the most important findings came from station metadata. The feed has 2,085 locations, but only 1,184 have a station code. Most uncoded locations are public racks, with median capacity of only two bikes. A fixed two-bike shortage threshold would be misleading for these locations. In the final window, every uncoded observation was stale, compared with just 4.24 percent of coded observations. I preserve all observations for quality analysis and use coded locations for operational queries. This is a metadata-based proxy, not a verified classification of physical versus virtual stations. Valid observations also require an installed, renting station, a usable bike count and a fresh report.')
# 7
s=slide('06 / Findings','Low-bike inventory is widespread','26.52% of valid operational observations contain 0–2 bikes.','Sources: 01_station_shortage_rank.csv; 08_availability_distribution.csv; 03_shortage_episodes.csv; metrics.json')
fig,ax=plt.subplots(figsize=(6.2,3.6)); bars=ax.bar(av.availability_band,av.pct_of_valid_snapshots,color=['#'+AMBER,'#'+AMBER]+['#'+TEAL]*3); ax.set_ylim(0,48); ax.set_ylabel('Valid observations (%)'); ax.set_xlabel('Available bikes'); ax.bar_label(bars,fmt='%.1f%%',padding=3,fontsize=10); axstyle(ax); fig.tight_layout(); pic(s,fig,.65,2.06,6.2,3.6)
stat(s,7.1,2.05,2.7,1.72,f'{len(ties)}','100% shortage rate')
stat(s,9.98,2.05,2.7,1.72,f'{len(empty)}','Always empty')
text(s,'Three equally ranked examples',7.14,4.0,5.5,.45,17,NAVY,True)
for i,row in enumerate(empty.head(3).itertuples()): text(s,f'{row.station_name}',7.14,4.53+i*.38,4.15,.35,15,INK); text(s,f'{row.valid_snapshots:,}',11.28,4.53+i*.38,1.38,.35,15,TEAL,True,PP_ALIGN.RIGHT)
text(s,'Valid observations per station shown at right.',7.14,5.75,5.5,.4,11,MUTED)
box(s,.65,6.18,12.03,.52,PALE); text(s,f'Q3: {ep:,} observed shortage episodes across {len(episodes):,} stations; gaps can split an episode.',.79,6.28,11.7,.32,15,INK,True)
note(s,'Shortage findings','0:55',f'Across {valid:,} valid operational observations, {low:,} have zero to two bikes, or {rate:.2%}. This is an observation-level rate, not the percentage of riders who could not rent a bike. There are {len(ties)} stations tied at a 100 percent shortage rate, and {len(empty)} were empty in every valid observation. These three examples tie on the substantive ranking criteria; the ID is only a deterministic final tie-breaker. Q1 also uses empty rate, average bikes and capacity to order candidates. Q3 uses a window function to identify episode starts: {ep:,} observed episodes across {len(episodes)} stations. Gaps in fresh reports can split an episode, so these are not exact counts of physical events. Operators should verify persistent empty readings before dispatching a truck.')
# 8
s=slide('07 / Findings','Noon was the observed peak—not a daily rule','All 24 local hours are represented; the window mainly covers Sunday, Dec 6.','Source: 02_shortage_by_hour.csv; final_data_integrity.json. Rates rounded in query output.')
fig,ax=plt.subplots(figsize=(8.0,4.0)); ax.plot(hourly.local_hour,hourly.shortage_rate*100,color='#'+TEAL,marker='o',markersize=4,linewidth=2); ax.axhline(rate*100,color='#'+MUTED,ls='--',lw=1,label='Overall rate'); ax.scatter([peak.local_hour,trough.local_hour],[peak.shortage_rate*100,trough.shortage_rate*100],s=65,color='#'+AMBER,zorder=5); ax.set_xticks(range(0,24,2)); ax.set_xlabel('Chicago local hour'); ax.set_ylabel('Shortage rate (%)'); ax.set_ylim(24,29); ax.legend(frameon=False,loc='lower left'); axstyle(ax); fig.tight_layout(); pic(s,fig,.65,2.06,8,4)
stat(s,8.9,2.12,3.79,1.7,f'{peak.shortage_rate:.2%}','12 PM peak')
stat(s,8.9,4.02,3.79,1.7,f'{trough.shortage_rate:.2%}','10 PM low')
text(s,'Hours 23, 0 and 1 span two nights; most other hours span one day. Do not generalize.',.66,6.34,12,.42,15,TEAL,True)
note(s,'Hourly shortage','0:35','Next, I grouped the shortage indicator by Chicago local hour. The highest observed rate is 28.01 percent at noon, compared with 25.38 percent at 10 PM. The spread is only about 2.6 percentage points. Importantly, this window mainly covers one Sunday, and a few overnight hours appear twice. It gives a useful snapshot of when to investigate, but it does not establish a recurring daily pattern or a weekday commuting peak.')
# 9
s=slide('08 / Findings','Historical departures alone are not enough','The cross-source station-hour comparison has almost no linear association.','Sources: 05_demand_vs_shortage.csv; sql/05_demand_vs_shortage.sql; metrics.json')
fig,ax=plt.subplots(figsize=(7.6,4.0)); ax.scatter(demand.avg_daily_departures,demand.shortage_rate*100,s=9,alpha=.12,c='#'+TEAL,edgecolors='none'); ax.set_xlabel('Historical average departures per station-hour per day'); ax.set_ylabel('Observed shortage (%)'); axstyle(ax); fig.tight_layout(); pic(s,fig,.65,2.05,7.6,4)
stat(s,8.48,2.05,4.2,1.74,f'{r:.4f}','Pearson correlation')
stat(s,8.48,3.98,4.2,1.74,f'{len(demand):,}','Station-hour comparisons',f'{demand.station_id.nunique():,} matched stations')
box(s,.66,6.24,12,.47,PALE); text(s,'Observed departures ≠ unmet demand. Annual averages and a one-day status window are not comparable forecasts.',.8,6.34,11.72,.33,14,INK,True)
note(s,'Historical usage vs shortage','0:40','I also joined average historical departures with shortage rate at station-hour grain, requiring at least ten valid observations per group. This produced 27,400 comparisons across 1,156 stations. The Pearson correlation is around negative 0.023, which is essentially no observed linear association here. That does not mean demand never affects shortages. Departures measure actual usage, not unmet demand, and empty stations can suppress departures. The time periods are also mismatched. The practical implication is that the priority list should use fresh inventory directly, with historical usage as supporting context rather than as a standalone predictor.')
# 10
s=slide('09 / Scale and performance','Checkpoint recovery caught up with the feed','The restarted streaming job resumed at batch 35, then returned to one snapshot per batch.','Sources: streaming_recovery_metrics.json; final_data_integrity.json; analysis_runtime.json')
b=pd.DataFrame(recovery['batches']); fig,ax=plt.subplots(figsize=(7.5,3.4)); ax.bar(b.batch_id,b.rows/1000,color=['#'+(TEAL if n>2085 else AMBER) for n in b.rows],width=.85); ax.set_xlabel('Recovered batch ID'); ax.set_ylabel('Records (thousands)'); axstyle(ax); fig.tight_layout(); pic(s,fig,.65,2.06,7.5,3.4)
stat(s,8.45,2.08,4.23,1.75,f"{recovery['recovery_rows']/1e6:.2f}M",'Rows recovered','56 committed recovery batches')
stat(s,8.45,4.0,4.23,1.75,f"{runtime['run_queries_wall_seconds']:.3f} s",'8 queries + export','EDA + figures: 6.14 s')
text(s,'1,526 / 1,526 target snapshots matched • zero duplicate keys • batch 91 excluded locally',.66,5.78,12,.53,16,TEAL,True)
text(s,'Batch 35: 62,550 records / 47.402 s ≈ 1,320 records/s (single-batch measurement).',.66,6.4,12,.38,14,MUTED)
note(s,'Recovery and performance','0:45','To test recovery, I stopped the cluster while the collector continued writing raw data. When I restarted the same job, Spark resumed at batch 35, processed 2.83 million additional rows, and eventually returned to one snapshot per batch. Every one of the 1,526 target snapshots was present, with zero duplicate station-time keys. I excluded one uncommitted batch locally before running the analysis. The first recovery batch processed 62,550 records in about 47 seconds, roughly 1,320 per second for that batch only. DuckDB ran eight queries and generated outputs in 18 seconds, and EDA took another six seconds. Partitioned Parquet, the metadata broadcast join and Atlas’s bounded retention support those workloads.')
# 11
s=slide('10 / Validation','Check the numbers before trusting the AI','Independent evidence at three layers, plus final dataset integrity.','Sources: bronze_silver_validation.json; sql_mql_crosscheck.json; claude_mcp_validation.json; final_data_integrity.json')
for y,head,value,body in [(2.05,'Bronze → Silver','6,255 / 6,255','3 sampled pre-recovery snapshots; zero field mismatches.'),(3.25,'DuckDB SQL vs MongoDB MQL','68,008 / 18,193','Both engines: valid / shortage counts; 26.75% in a fixed 60-min window.'),(4.45,'Claude MCP → independent SQL','11 / 11 checks','18,055 valid; 4,816 low; 26.67%; same top-five ranking (15-min window).')]:
    box(s,.65,y,12.0,1.06,WHITE,LINE); text(s,head,.85,y+.15,4.02,.56,18,NAVY,True); text(s,value,4.95,y+.16,3.25,.55,23,TEAL,True); text(s,body,8.13,y+.13,4.38,.84,14,INK)
text(s,'LIVE DEMO  →  raw feed in GCS · DuckDB query · read-only MCP · saved validation evidence',.66,5.94,12,.56,19,TEAL,True)
text(s,'The two short validation windows use the original full-feed validity filter, not the final operational view.',.67,6.58,12,.3,12,MUTED)
note(s,'Validation and demo','2:30 (including ~1:45 demo)','I validated three layers independently. First, Python recalculated the rules from raw JSON for three snapshots, matching all 6,255 Silver records on the tested fields. Second, SQL and MongoDB MQL returned exactly the same valid and shortage counts in a fixed hour. Third, I reproduced Claude’s original read-only MCP output from archived Parquet, and all eleven checks matched, including its top-five ranking. These checks use their original early windows, not the final operational dataset.\n\n[Switch to Cloud Shell and run the prepared demo commands in speaker_script.md. Show a recent Bronze object; run the original Q2 SQL over the frozen Silver data and show the results. Display the recovery and validation JSONs. Then ask Claude MCP to count station metadata documents and recent status documents. The status count may be zero because Spark is stopped and the TTL expires data; explain this, and show the archived validated MCP result. Never expose connection strings.]')
# 12
s=slide('11 / Conclusion','Use fresh inventory to guide rebalancing review','A reproducible monitoring system—not a validated dispatch policy.','Sources: final outputs; README §8–14. Operational recommendations are heuristic.')
panel(s,.66,2.13,3.86,2.95,'01  Prioritize','Review persistently empty and low-bike coded stations first.\n\nCheck report freshness and station conditions before acting.',PALE)
panel(s,4.73,2.13,3.86,2.95,'02  Monitor','Track changes by local hour; investigate the noon peak in this window.\n\nExpand coverage before generalizing.')
panel(s,8.8,2.13,3.86,2.95,'03  Combine','Use live stock as the main signal and historical trips as context.\n\nDepartures alone did not explain shortage.')
text(s,'Limitations: one mostly Sunday window; metadata proxy; fixed threshold; no causal or field validation.',.69,5.55,11.95,.6,18,MUTED)
text(s,'Deliverables: GitHub repository  •  reproducible SQL / Python  •  charts and verification outputs',.69,6.34,11.95,.44,16,TEAL,True)
note(s,'Conclusions','0:35','To wrap up, I would recommend using the fresh inventory data to build a candidate list for rebalancing review, checking the tied stations and their data coverage first. I would monitor the observed noon peak, but collect more days before treating it as a pattern. Historical rides provide useful context, but they cannot replace current availability. The system demonstrates a working streaming and analytical pipeline with independently checked results. The next step for real operations would be longer observation and field validation of the prioritization rule. Thank you.')
P.mkdir(exist_ok=True); prs.save(P/'Divvy_Final_Presentation.pptx')
script=['# Divvy Bike Availability Monitoring — recording script','', 'Target: about 10 minutes, including the demo. Use the notes conversationally; do not read the bracketed directions aloud. All final status findings describe the frozen 26.48-hour Silver window.', '']
for i,(title,timing,body) in enumerate(notes,1): script.extend([f'## Slide {i} — {title} ({timing})','',body,''])
script.extend(['## Demo preparation (before recording)','', 'Keep Dataproc stopped unless you explicitly choose to demonstrate new streaming data. The existing recovery evidence is sufficient to demonstrate past operation; the live collector and read-only MCP metadata query are live demos. In Atlas allowlist the current Cloud Shell client IP as necessary. In Cloud Shell, set the read-only URI without echoing it (see `mcp/README.md`), start Claude from the repository, approve the MCP server, and confirm `/mcp`. Never reveal the URI, token or password. Rehearse this before recording. Do not restage or overwrite the frozen final outputs.','', '### A. Show live collection (Cloud Shell, ~20 s)','```bash','cd ~/divvy-bike-availability','export BUCKET=qili2-scalable-data-2026-divvy-qi-20261205','gcloud scheduler jobs describe divvy-poll --location=us-central1 --format="yaml(state,lastAttemptTime)"','gcloud storage ls --recursive "gs://${BUCKET}/bronze/gbfs/station_status/" | grep "\\.json$" | sort | tail -3','```','Say: the collector writes raw minute-level snapshots independently of the Spark cluster.','', '### B. Run original Q2 SQL on frozen Silver (~25 s)','```bash',"python - <<'PY'",'import duckdb, json','from pathlib import Path','con = duckdb.connect()',"con.execute(\"SET TimeZone='UTC'\")",'root = Path(\"local_data/silver/station_status\")','assert {p.name for p in root.glob(\"batch_id=*\")} == {f\"batch_id={i}\" for i in range(91)}',"con.execute(\"CREATE VIEW station_status AS SELECT * FROM read_parquet('local_data/silver/station_status/**/*.parquet', hive_partitioning=true, union_by_name=true)\")",'metadata = json.loads(Path(\"local_data/station_information.json\").read_text())','codes = [(str(s[\"station_id\"]),) for s in metadata[\"feed\"][\"data\"][\"stations\"] if s.get(\"short_name\")]','con.execute(\"CREATE TABLE coded(station_id VARCHAR PRIMARY KEY)\")','con.executemany(\"INSERT INTO coded VALUES (?)\", codes)','con.execute(\"CREATE VIEW operational_status AS SELECT s.* FROM station_status s JOIN coded c USING(station_id)\")','q2 = con.execute(Path(\"sql/02_shortage_by_hour.sql\").read_text()).df()','print(q2.sort_values(\"shortage_rate\", ascending=False).head(5).to_string(index=False))','PY','```','Say: this is the original Q2 SQL running over the frozen, committed Silver Parquet, not a new ingestion run. Noon is the peak in this captured window. If Cloud Shell temporary data has expired, restage before recording, isolate the original committed batches 0–90, and rerun the integrity check; alternatively show the saved Q2 output and label it as archived.','', '### C. Show recovery and numerical checks (~20 s)','```bash','cat outputs/sql_mql_crosscheck.json','python - <<\'PY\'','import json','for name in ["final_data_integrity", "claude_mcp_validation"]:','    d=json.load(open(f"outputs/{name}.json"))','    print(name, "all_checks_passed:", d["all_checks_passed"])','PY','```','Open `outputs/streaming_recovery_metrics.json` if time permits.','', '### D. Claude MCP live read-only demo (~40 s)','Use the prepared Claude Code terminal. Paste:', '```text','Use only the read-only MongoDB MCP tools. In database divvy, count the documents in stations and station_status. Report the counts, and if status documents exist, report the latest snapshot timestamp in UTC. Do not modify anything or use local files. If station_status is empty, say so explicitly.','```','The live status collection may be empty because the 90-minute TTL expired after Spark was stopped. The stations collection is not subject to that TTL. Do not claim this live result equals the earlier validation. Show `outputs/claude_mcp_analysis.md` and `outputs/claude_mcp_validation.json` as archived evidence of the verified 15-minute numerical analysis. If the MCP call takes longer than expected, show the evidence and explain the connection/TTL limitation honestly.','', '### Recording finish','Return to slide 12. Show the repository README briefly if time permits. Do not run cleanup until the recording and all submissions are verified.'])
(P/'speaker_script.md').write_text('\n'.join(script)+'\n')
print(f'Created {len(prs.slides)} slides with notes.')
