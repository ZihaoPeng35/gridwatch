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
- The place-to-BA mapping in `ba_places.csv` is the team's curation from public BA service-territory
  descriptions; it is an approximation for weather weighting, not an official footprint.
