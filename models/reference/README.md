# Reference data (stage 3 seed for Cloud SQL `ref`)

Small derived tables, committed. The raw downloads go to `data/reference_raw/` (gitignored).
No NYISO file is committed, only the 11-row zone table derived from one.

```
python -m models.reference.build_reference --download   # fetch missing sources, rebuild CSVs
python -m models.cloudsql.load_reference --apply-ddl     # into Cloud SQL (env: models/cloudsql/db.py)
python -m models.cloudsql.export_reference --sink gcs:<bucket>   # reference/{table}/{YYYYMMDD}_{sha16}.csv
```

| File | Rows | Content |
|---|---|---|
| `balancing_authority.csv` | 86 | 72 U.S. BAs (incl. 12 retired, 13 generation-only) + 14 EIA regional totals (`is_region=true`). One row per SCD2 version |
| `ba_weather_exclusions.csv` | 13 | Non-region BAs without weather points, with the reason (all generation-only) |
| `nyiso_zone.csv` | 11 | PTID, `pal` spelling, `isolf` column name |
| `ba_places.csv` | 125 | **Curated** input: 1–3 most populous U.S. places in each load-serving BA's footprint |
| `weather_point.csv` | 120 | One Census place per point (SCD1) |
| `ba_weather_weight.csv` | 250 | 59 BAs × their points × 2 Census vintages (SCD2) |

## Rules

- **Timestamps** are ISO 8601 UTC (`YYYY-MM-DDTHH:MM:SSZ`); `valid_to` is empty for open versions.
- **Start of history**: the first version of every key is valid from `2000-01-01T00:00:00Z`, so
  facts of any year find a version.
- **BA versions**: start at local midnight (BA time zone) of the EIA *Activation Date*, else at the
  start of history; end at local midnight of the EIA *Retirement Date* (closed without a successor).
  Example: WACM and WAUW close and SWPW and BHBA open on 2026-04-01.
- **`time_zone`**: the EIA reporting zone mapped to IANA (`Eastern` → `America/New_York`, `Central`
  → `America/Chicago`, `Mountain` → `America/Denver`, `Pacific` → `America/Los_Angeles`, `Arizona`
  (MST all year) → `America/Phoenix`). Regions use the Regions sheet zone.
- **`publishes_forecast`** = not a generation-only BA (EIA: generation-only BAs report neither
  demand nor a forecast). SPA stays `true`: the bulk BALANCE file carries SPA forecasts through
  Nov 2026 even though the live API currently returns only `D` for SPA.
- **Excluded**: the 9 Canadian/Mexican BAs (AESO, BCHA, HQT, IESO, MHEB, NBSO, SPC, CEN, CFE) are
  not in the table at all (they appear only as interchange neighbours). Generation-only BAs get no
  weather points (`ba_weather_exclusions.csv`).
- **Weather points**: incorporated places only (Census estimates do not cover CDPs). Where a city
  is served by another BA, it is not reused (Los Angeles → LDWP not CISO; Seattle → SCL; Tacoma →
  TPWR; Portland → PGE). Adjacent suburbs that add no weather diversity were dropped to stay within
  120 points. Some small BAs use the nearest city in their territory as a weather proxy (see the
  `note` column). Points may be shared by BAs (e.g. Colorado Springs: WACM and later SWPW).
  Lat/lon = Gazetteer internal point.
- **Weights** = place population / sum over the BA's places, rounded to 8 decimals, per vintage.
  `census_vintage` = the estimate year. Vintage 2024 is the 2024 estimate as published in Vintage
  2024 (`SUB-EST2024`); vintage 2025 comes from `SUB-EST2025`. `valid_from`: the oldest vintage =
  start of history; each later vintage Y = July 1 of Y + 1 (estimates refer to July 1 of Y and are
  published the following spring).

## Weather stations (`weather_station.csv`)

```
python -m models.reference.build_weather_stations --download   # station lists -> data/reference_raw/
```

One row per weather point: the NOAA station whose hourly *actual* temperatures stand in for the
point (`python -m ingest.backfill isd`). Columns: `point_id, usaf, wban, icao, ghcnh_id,
station_name, station_lat, station_lon, distance_km, begin, end` (`begin`/`end` from isd-history).

- **Two NOAA products.** ISD-Lite (hourly, UTC, one small file per station-year) covers the
  closed years. NOAA froze ISD in Aug 2025 (isd-history `END` and the ISD-Lite files stop there),
  so 2025 onwards comes from its successor GHCNh (same stations; `ghcnh_id` = `USW000` + WBAN,
  else matched by ICAO). On Chicago Midway Jan-Aug 2025, our hourly reduction of GHCNh equals the
  ISD-Lite value in 99.6% of hours.
- **Eligible station**: U.S., `BEGIN <= 20150701` and `END >= 20250701` (alive until ISD's end),
  has a GHCNh id, and GHCNh serves its current-year file (HTTP HEAD; `--no-verify` skips this).
- **Choice**: haversine distance from the point; the nearest eligible station **with an ICAO code**
  (an airport) within 60 km, else the nearest eligible one without. Beyond 60 km the point is
  reported as unmapped. Points may share a station (the backfill downloads it once).
- **Known proxy**: `ca-san-francisco` maps to Half Moon Bay (52.5 km): the Gazetteer internal
  point of San Francisco city lies offshore (the city includes the Farallon Islands), so SFO is
  out of range. `nd-williston` maps to Watford City (52.7 km): Williston's airport moved in 2019
  (KISN -> KXWA), so neither record covers 2015-2025 on its own.

## Sources

- U.S. Energy Information Administration, *EIA-930 Reference Tables*,
  https://www.eia.gov/electricity/930-content/EIA930_Reference_Tables.xlsx (sheets `BAs`, `Regions`;
  "Reference tables updated 11/25/2026"). Public domain. Source: U.S. Energy Information Administration.
- U.S. Census Bureau, Population Division, *City and Town Population Totals*, Vintage 2024 and
  Vintage 2025: `.../popest/datasets/2020-2024/cities/totals/sub-est2024.csv` and
  `.../2020-2025/cities/totals/sub-est2025.csv` on www2.census.gov (SUMLEV 162). Public domain.
- U.S. Census Bureau, *2025 Gazetteer Files, Places*,
  `.../geo/docs/maps-data/data/gazetteer/2025_Gazetteer/2025_Gaz_place_national.zip`. Public domain.
- NYISO public market data, `http://mis.nyiso.com/public/csv/pal/{YYYYMMDD}pal.csv` (zone names and
  PTIDs only; the file itself is not redistributed).
- NOAA National Centers for Environmental Information, *Integrated Surface Database (ISD-Lite)*:
  station history https://www.ncei.noaa.gov/pub/data/noaa/isd-history.csv and data
  `https://noaa-isd-pds.s3.amazonaws.com/isd-lite/data/{YYYY}/{USAF}-{WBAN}-{YYYY}.gz` (NOAA Open
  Data Dissemination; format: `isd-lite/isd-lite-format.txt`). Public domain.
- NOAA National Centers for Environmental Information, *Global Historical Climatology Network
  hourly (GHCNh)*: station list `.../global-historical-climatology-network/hourly/doc/ghcnh-station-list.csv`
  and `.../hourly/access/by-year/{YYYY}/psv/GHCNh_{id}_{YYYY}.psv` on www.ncei.noaa.gov/oa.
  Public domain.
- The place-to-BA mapping in `ba_places.csv` is the team's curation from public BA service-territory
  descriptions; it is an approximation for weather weighting, not an official footprint.
