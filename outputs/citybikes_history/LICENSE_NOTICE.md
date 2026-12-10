# License and attribution notice — `outputs/citybikes_history/`

The files in this directory are **derivative aggregate outputs** produced from the CityBikes
October 2026 Divvy statistics dump:

- Source: <https://data.citybik.es/dumps/by-network/2026/202610-divvy-stats.parquet> (14,732,001 bytes; downloaded to `/tmp`, **not** redistributed in this repository)
- Documentation: <https://data.citybik.es/>
- Collector: <https://github.com/citybikes/analytics/blob/master/collect.py>

**Attribution.** Bike-share data by CityBikes contributors and available from https://data.citybik.es.

**Citation.** CityBikes contributors. (2026) Bike-share data retrieved from https://data.citybik.es.

**License.** The CityBikes data is made available under the Open Database License (ODbL) v1.0
(<https://opendatacommons.org/licenses/odbl/1-0/>). The derivative database outputs in this directory
(CSV and JSON tables of station, station-day, hour and date aggregates) are likewise offered under
ODbL v1.0, with this attribution and provenance retained. The figures (PNG) are produced works based on
those outputs and carry the attribution line. No ownership of the underlying data is claimed.

**Third-party terms.** The underlying station data originates from the Divvy (Lyft Bikes and Scooters,
LLC) GBFS feed and may be subject to its operator's own terms, including the Divvy Data License
Agreement (<https://divvybikes.com/data-license-agreement>), which also governs the other Divvy data used
in this project. Basemap tiles in `historical_shortage_map.png`: © Esri — Esri, DeLorme, NAVTEQ (World
Light Gray Canvas).

Use in this repository is non-commercial, aggregate course analysis (ADSP 32030). No rider-level data is
contained in the CityBikes dump or in these outputs.
