# Explanatory variables for a flat-price prediction model

Working notes for the Ursynów / Warsaw flat-price model. The list is intentionally broad:
most ideas need external data, so they are grouped by theme and tagged with likely data sources.

## 0. Framing

Decide these before building features:

- **Target**: `price_per_sqm_norm` (inflation-normalized price per m², from `_norm` columns). Use this as the default target; do not include HICP/CPI deflator as a predictor when using it.
- **Unit**: one row per transaction. The current parquet is already filtered to
  `lok_funkcja == "mieszkalna"` (filtered, then column dropped).
- **Validation**: out-of-time split (e.g. train ≤ 2023, validate 2024, test 2025–2026)
  and spatial cross-validation (blocks/hexagons), not random K-fold.
- **Leakage rule**: any neighbourhood/building aggregate must exclude the current
  transaction (leave-one-out or out-of-fold).

## 1. Flat-level physical attributes

Mostly available directly from RCN `ms:lokale`.

| Feature | Type | Source | Notes | Importance | Difficulty | Status |
|---|---|---|---|---|---|---|
| `lok_pow_uzyt` — usable area | numeric | RCN | Strongest single predictor; use log/area bands  | High | Low | Implemented |
| `lok_pow_przyn` — ancillary area | numeric | RCN | Balcony/terrace/storage; often missing  | Medium | Low | Implemented |
| total area = usable + ancillary | numeric | derived | Missing ancillary area is treated as zero; flagged by `has_ancillary_area`  | Medium | Low | Implemented |
| ancillary / usable ratio | numeric | derived | Captures balcony/terrace premium  | Medium | Low | Implemented |
| `lok_liczba_izb` — number of rooms | numeric/categorical | RCN | Also rooms = 0 for some layouts; check  | High | Low | Implemented |
| average room size = area / rooms | numeric | derived | Proxy for layout quality  | Medium | Low | Implemented |
| rooms per 10 m² | numeric | derived | Compact vs spacious layouts  | Low | Low | Implemented |
| `lok_nr_kond` — floor | numeric | RCN | 1 = parter in this extract; encode negatives and top floor separately  | High | Low | Implemented |
| relative floor = floor / building floors | numeric | derived + EGiB/BDOT10k + OSM | Captures low/high-floor premiums  | High | Medium | Implemented |
| top-floor indicator | boolean | derived | Top-floor premium vs roof/heat risk  | Medium | Low | Implemented |
| ground-floor indicator | boolean | derived | Garden/traffic/noise trade-offs  | Medium | Low | Implemented |
| floor bands (1, 2–3, 4–6, 7+) | categorical | derived | Non-linear floor effects; negatives get `below_ground`  | Medium | Low | Implemented |
| `nier_pow_gruntu` — land share | numeric | RCN | **100% null** in the current Ursynów extract (0/12,975); drop or source from EGiB  | Low | Low | Skipped |
| `nier_udzial` — ownership share | categorical/filter | RCN | Kept as column; partial-share transactions removed (kept `1/1` or null)  | Low | Low | Skipped |
| separate garage/parking space | boolean | RCN re-download | Often transacted separately; match by building + date  | Medium | High | Implemented |
| storage/cellar | boolean | listings | Rarely in RCN  | Low | High | Not in scope |
| balcony / terrace / garden | boolean | listings / ancillary area | Distinguish type, not just presence  | Medium | High | Not in scope |
| ceiling height | numeric | listings / floor plans | Premium in pre-war stock  | Medium | High | Not in scope |
| window orientation | categorical | listings / floor plans | South/west vs north; noisy source  | Medium | High | Not in scope |
| view type (park, river, courtyard, street) | categorical | geodata + CV | Requires viewshed or image analysis  | High | High | Not in scope |
| sunlight hours | numeric | LiDAR / 3D model | Flat/unit-facing estimate; strong for low floors/courtyards, differs by building side  | High | High | Not in scope |
| condition / standard (to renovate, good, high) | ordinal | listings / text / photos | Strong but only in listing data | High | High | Not in scope |
| renovation year / age since renovation | numeric | listings / permits | Better than building age alone | High | High | Not in scope |
| heating type | categorical | listings / building data | District heating vs gas vs electric  | Medium | High | Not in scope |
| utilities (water, sewage, gas, fibre) | boolean | listings | Mostly constant in Warsaw  | Medium | Medium | Blocked |
| elevator in building | boolean | derived from building floors / listings | Usually inferred from building floor count  | Medium | Medium | Implemented |
| disabled access | boolean | listings / building data | Small niche effect  | Low | Medium | Blocked |
| VAT status (`tran_vat`, `lok_vat`) | categorical | RCN | `vat_charged` / `no_vat` / `not_reported`; raw VAT amounts retained  | Medium | Low | Implemented |
| transaction type (`tran_rodzaj_trans`) | categorical | RCN | Free market vs other  | Medium | Low | Implemented |
| market segment (`tran_rodzaj_rynku`) | categorical | RCN | Primary vs secondary market  | Medium | Low | Implemented |
| seller/buyer type | categorical | RCN | Person vs company vs public entity  | Low | Low | Implemented |

**Status legend:** `Implemented` = produced by `apartment_prices.pipeline`; `Skipped` = deliberately dropped as unusable/redundant; `Blocked` = needs listing/building data not available locally; `Not in scope` = High-difficulty items deferred to a later iteration.

**Implementation notes:** building floors come from the national EGiB WFS (`KONDYGNACJE_NADZIEMNE`, joined via the `ID_BUDYNKU` embedded in `lok_id_lokalu`) and OSM `building:levels` (polygon containment, then nearest within 25 m). EGiB is downloaded in 1,000-feature pages. OSM is downloaded in tiles (4×4 by default); ways sharing a node or a `building` relation are treated as parts of one building, and the tallest part's floor count and edit date are applied to every part, so a flat whose point falls on an attached garage does not inherit the garage's single storey. Duplicate ways returned by adjacent tiles are deduplicated by OSM id. When both sources have a value, the one with the later timestamp wins: OSM element last edit vs the BDOT10k county `Data_aktualizacji` snapshot date (the cadastral service has no building-level version date); ties prefer the cadastral value. A missing value is filled from the other source, and the chosen source/date are recorded as `building_floor_source` / `building_floor_date`. The cadastral service is intermittently unavailable; in that case the pipeline falls back to OSM-only floors and records missing floors as null rather than failing. Up to two distinct Overpass endpoints are tried per tile; failed tiles are skipped and, if no OSM data can be downloaded at all, floor counts resolve to null rather than aborting the run. If a flat floor still exceeds the resolved building floor count, the building count, its source/date and all derivatives (`relative_floor`, `is_top_floor`, `has_elevator`) are nulled; the reported flat floor itself is kept. `has_elevator` is a heuristic only: true when the resolved building has at least 4 floors, null when the count is missing or rejected, with no listing or building-amenity data used. Garage flags come from re-downloading `ms:lokale`, filtering `lok_funkcja == "garaz"` and matching the same building within ±365 days; all thresholds and column names live in `config`.

**Data availability in the current Ursynów extract** (12,975 residential transactions after `nier_udzial` filter):
`nier_pow_gruntu` is 100% null; `lok_pow_przyn` is present for only ~18% of rows (2,304);
`nier_udzial` is `1/1` or null (partial shares removed); `lok_nr_kond` nulls ~1.8%. Handle missingness explicitly.

## 2. Building-level and immediate surroundings

| Feature | Type | Source | Notes | Importance | Difficulty | Status |
|---|---|---|---|---|---|---|
| building footprint area | numeric | BDOT10k | Density and scale proxy | Low | Medium | Implemented |
| building perimeter / shape index | numeric | BDOT10k | Compact vs elongated blocks | Low | Medium | Implemented |
| number of floors | numeric | BDOT10k | `liczbaKondygnacji`: above-ground storeys; needed for relative floor | High | Medium | Implemented |
| building height | numeric | LiDAR / OSM / listings | BDOT10k does not store height | Medium | Medium | Not in scope |
| building function/type | categorical | BDOT10k | Multi-family, tenement, detached, service | Medium | Medium | Implemented |
| construction year | interval (min/max/mid) | dated GUGiK orthophotos + EGiB footprints + per-epoch SAM segmentation | District-only annual `exists` / `in construction` / `not exists` labels from colour-or-shape continuity with the newest photo; same-year sheets are mosaicked on a common crop grid; first dated image showing a roof bounds the year, pre-2005 coverage leaves an open lower bound | High | High | Implemented |
| building age | interval (min/max/mid) | derived | Age = transaction year − construction year; open bounds propagate as null age bounds | High | High | Implemented |
| renovation / thermal modernisation | boolean/year | permits / listings | Prefab blocks renovated in the 2000s | High | High | Not in scope |
| construction technology/material | categorical | listings / building documentation | Not in BDOT10k | Medium | High | Not in scope |
| roof type | categorical | OSM | `roof:shape` tag from OSM buildings | Low | Medium | Implemented |
| number of units in building | numeric | RCN grouping / cadastre | Scale, anonymity, management quality | Medium | Medium | Not in scope |
| units per floor / staircases | numeric | cadastre / floor plans | Dense buildings vs small condos | Low | High | Not in scope |
| building-level transaction count | numeric | RCN | Liquidity and comparables availability | Medium | Low | Skipped |
| building-level average price/m² | numeric | RCN (leave-one-out) | Very strong local signal | High | Low | Skipped |
| building-level price dispersion | numeric | RCN | Heterogeneity within building | Low | Low | Skipped |
| floor-area ratio / built-up intensity (200 m buffer) | numeric | BDOT10k building footprints | Built footprint area / buffer area around building; captures local urban intensity better than parcel coverage | Medium | Medium | Implemented |
| age of surrounding buildings | numeric | EGiB footprints + orthophoto-derived years | Leave-one-out 150 m buffer: neighbour count, known-year share, mean/median/std/IQR age and cohort shares (≤2005, 2006–2010, 2011–2015, 2016–2020, 2021+) | Medium | High | Implemented |

**Construction-year implementation notes:** the GUGiK orthophoto sheet index is
queried per-year with retries; downloaded sheets are clipped to the district and
the originals are deleted. Legacy PUWG sheets are reprojected into EPSG:2180,
including files that store northing in file X and easting in file Y. A checkpointed
tile manifest lets interrupted runs resume from the clipped tiles already on disk.
Only cadastral buildings inside the district polygon are labelled. Acquisition
dates within a year are mosaicked and resampled to a common 0.5 m crop grid, so
partial-date coverage and differing source resolutions do not create false
unknowns. SAM segments each dated building crop, but the image embedding is
computed once per orthophoto tile and reused for all buildings on that tile. Colour
similarity and segmented-shape IoU against the newest photo are combined with OR,
then decoded monotonically. Open lower bounds remain possible because Ursynów has
no orthophoto coverage before 2005.
| standard/maintenance of surroundings | ordinal/numeric | Street View / CV / municipal data | How well nearby buildings/common areas are maintained (facade condition, renovation, litter/graffiti proxies); aggregate over nearby buildings/buffer | Medium | High | Skipped |
| parking ratio (spaces per unit) | numeric | cadastre / listings | Scarce parking = premium | Medium | High | Implemented |
| common amenities (lift, gym, pool, playground) | boolean | listings | New developments | Medium | High | Not in scope |
| heritage / monument status | boolean | conservation register | Renovation constraints, prestige | Medium | Medium | Blocked |
| energy performance class | ordinal | energy certificates | Increasingly relevant | Medium | High | Not in scope |
| facade condition | ordinal | Street View / CV | Proxy for maintenance | Medium | High | Skipped |
| building adjacency / privacy | numeric | BDOT10k | Average distance/obstruction metric for the whole building outline; building-level proxy for privacy | Medium | Medium | Implemented |

**Verified BDOT10k building attributes** (Dz.U. 2021 poz. 1412, Załącznik nr 2 and nr 3):
`funkcjaOgolnaBudynku`, `przewazajacaFunkcjaBudynku`, `funkcjaSzczegolowaBudynku`,
`liczbaKondygnacji`, `nazwa`, `zabytek`, `identyfikatorEGiB`, geometry. BDOT10k does **not**
store building height, construction year, construction material, roof type, or elevators.
`liczbaKondygnacji` is the number of above-ground storeys; it is not collected for sacred,
production and warehouse buildings, may be missing, and special values are documented in
`uwagi`. In the current Ursynów RCN extract `lok_nr_kond` runs 1..17 (no 0), i.e. 1 = parter,
so relative floor can be approximated as `lok_nr_kond / liczbaKondygnacji` after handling
basement (-1) and missing values. Join buildings by EGiB identifier where possible; otherwise
a spatial join can attach the wrong part of a multi-part building.

## 3. Location and accessibility

| Feature | Type | Source | Notes | Importance | Difficulty | Status |
|---|---|---|---|---|---|---|
| coordinates x/y (EPSG:2180) | numeric | RCN | Let tree models find spatial patterns  | Medium | Low | Implemented |
| lon/lat | numeric | RCN | For external joins and maps  | Low | Low | Implemented |
| MSI neighbourhood (`osiedle`) | categorical | Warsaw MSI / ZDM | Ursynów has 13 MSI areas: Dąbrówka, Grabów, Jeziorki Północne, Jeziorki Południowe, Kabaty, Natolin, Pyry, Skarpa Powsińska, Stary Służew, Stary Imielin, Ursynów-Centrum, Ursynów Północny, Wyczółki; assign by point-in-polygon  | Medium | Medium | Not in scope |
| distance to Warsaw centre (PKiN / Śródmieście) | numeric | OSM / routing | Specify metric: straight-line (Euclidean/geodesic) or network travel time by car/PT; don’t mix silently  | Medium | Medium | Implemented |
| distance to nearest metro station | numeric | OSM / ZTM | Straight-line or network distance; Line 1 is a major driver in Ursynów  | High | Medium | Implemented |
| walking time / distance to metro | numeric | OSMnx / OSM network | Compute via pedestrian network (OSMnx/OSRM/Valhalla), not straight-line  | High | Medium | Implemented |
| distance to tram/bus stop | numeric | OSM / ZTM | Straight-line or network distance; diminishing returns beyond ~300 m  | Medium | Medium | Implemented |
| number of PT lines / frequency | numeric | ZTM GTFS | Distinct PT lines and peak departures within the access walk radius; `pt_lines_count`, `pt_peak_departures_per_hour`  | Medium | High | Implemented |
| travel time to Centrum by PT | numeric | GTFS / routing | Fastest scheduled journey by public transport to Centrum (peak and off-peak); `pt_centre_travel_time_peak_min`, `pt_centre_travel_time_offpeak_min`  | Medium | High | Implemented |
| travel time to major job hubs by PT/car | numeric | GTFS / OSM routing | PT travel time to the configured job hubs (Służewiec, Centrum Śródmieście; Mokotów business district); `pt_job_hub_travel_time_peak_min`, `pt_job_hub_travel_time_offpeak_min`  | Medium | High | Implemented |
| walkability / 15-minute score | numeric | OSM POIs | Composite index  | Medium | Medium | Implemented |
| distance to Vistula / parks / Kabaty forest | numeric | OSM / land cover | Green and recreation premium  | High | Medium | Implemented |
| distance to schools and kindergartens | numeric | OSM / GUS | Family demand  | Medium | Medium | Implemented |
| distance to universities | numeric | OSM | Student rental demand  | Low | Medium | Implemented |
| distance to healthcare (clinics, hospitals) | numeric | OSM | Quality-of-life proxy  | Low | Medium | Implemented |
| distance to supermarkets / malls | numeric | OSM | Convenience  | Medium | Medium | Implemented |
| distance to restaurants, cafes, services | numeric | OSM | Urban amenity index  | Medium | Medium | Implemented |
| distance to sport/culture facilities | numeric | OSM | Lifestyle amenities  | Low | Medium | Implemented |
| street class / traffic volume | categorical/numeric | OSM / Overpass | Nearest road distance/class, major-road distance and major-road count within 200 m  | Medium | Medium | Implemented |
| distance to arterial roads (S2, S79, Puławska) | numeric | OSM | Accessibility vs noise  | Medium | Medium | Implemented |
| parking availability / parking pressure | numeric | Warsaw data / OSM | On-street parking zones  | Medium | High | Not in scope |
| bike infrastructure | numeric | OSM | Growing relevance  | Low | Medium | Implemented |
| planned infrastructure (metro extension, roads) | boolean/distance | city plans | Expectations can be priced in  | Low | High | Blocked |
| distance to city edge / open land | numeric | land cover | Development pressure  | Low | Medium | Implemented |
| isochrone area (10/15/30 min) | numeric | routing | Captures overall connectivity  | Medium | High | Not in scope |

**Status legend:** `Implemented` = produced by `apartment_prices.pipeline` from OSM/Overpass, GTFS or carried through from the RCN extract; `Blocked` = needs a dataset not available locally; `Not in scope` = deferred to a later iteration (non-distance features and isochrone areas).

**Implementation notes:** the GTFS features use the mkuran GTFS re-feed at `https://mkuran.pl/gtfs/warsaw.zip` (cached as `input_data` for `cache_max_age_days`) and the in-repo forward connection scan in `apartment_prices.transit_router.TransitRouter`; the official feed is not used by default because it omits the metro. Every distance is a straight-line Euclidean distance in EPSG:2180 from the RCN building point to the nearest matching OSM feature (`geopandas.sjoin_nearest`). `x` and `y` are the flat's EPSG:2180 geometry coordinates; `lon`/`lat` are carried through from the RCN extract. Categories, Overpass filters and output column names live under `ACCESSIBILITY` in `config`. Downloads use the district bbox expanded by `bbox_buffer_m` so features just outside the boundary are not lost. The Vistula / parks / Kabaty forest row is split into `river_distance_m`, `park_distance_m` and `forest_distance_m`. `metro_walk_distance_m` and `metro_walk_time_min` use the OSM foot network: walkable ways are downloaded, a node graph is built, and a multi-source Dijkstra from every metro station gives the network distance. The straight-line gap between each flat or station and its nearest network node is added to the network distance, and points farther than `max_snap_distance_m` from the network get nulls; time uses the configured `walking_speed_kmh`. `walkability_score` counts how many configured amenity categories have a feature within `walk_score_minutes` of walking at that speed. `centre_distance_m` uses the PKiN coordinates. Distances to polygons are zero inside the polygon; distances to lines are distances to the line. An Overpass outage yields nulls for the affected columns and a null `walkability_score` rather than failing the pipeline. Isochrone areas still need a routing engine and are deferred. Street features come from OSM `highway` ways under `STREET` in `config`: `nearest_road_distance_m` measures access to the nearest drivable road, `nearest_road_class` labels that road by the configured highway class, `nearest_major_road_distance_m` measures proximity to larger/noisier roads (motorway through secondary by default), and `major_road_count_200m` counts major-road segments within a 200 m buffer. An Overpass outage yields null distances/class/count for these columns.

## 4. Neighbourhood socio-demographics

| Feature | Type | Source | Notes | Importance | Difficulty |
|---|---|---|---|---|---|
| population density | numeric | GUS / NSP 2021 | Urban intensity  | Low | Medium |
| age structure (share 0–14, 65+) | numeric | GUS / NSP | Family vs elderly neighbourhoods  | Low | Medium |
| average household size | numeric | NSP | Housing demand structure  | Low | Medium |
| average wage / income | numeric | GUS / tax data | Affordability and neighbourhood status  | Medium | Medium |
| education level | numeric | NSP | Correlates with price  | Medium | Medium |
| unemployment rate | numeric | GUS | Local demand  | Medium | Low |
| internal migration balance | numeric | GUS | Growth vs decline  | Low | Low |
| crime rate | numeric | Police statistics | Safety perception  | Medium | Medium |
| voter turnout / civic engagement | numeric | election data | Neighbourhood quality proxy  | Medium | Medium |
| share of new residents | numeric | NSP / meldunek | Turnover and new-build share  | Medium | Medium |
| international/foreign residents | numeric | GUS | Niche in Warsaw  | Medium | Medium |
| school quality (e.g. EWD) | numeric | educational data | Family demand | Medium | High |
| kindergarten availability | numeric | GUS / city data | Family-friendly score  | Medium | Medium |
| job density | numeric | GUS / business registers | Live-work balance  | Medium | Medium |
| tourism intensity / Airbnb density | numeric | platform data | Rental pressure, nuisance  | Medium | Medium |
| rent level / gross rental yield | numeric | listings / rental portals | Investment demand  | Medium | Medium |
| social housing concentration | numeric | city data | Perceived quality; use carefully  | Medium | Medium |
| census grid aggregates | numeric | NSP 2021 grids | Finer than district | Medium | Medium |

## 5. Environment and quality of life

| Feature | Type | Source | Notes | Importance | Difficulty | Status |
|---|---|---|---|---|---|---|
| greenery / tree canopy cover (high-res) | numeric | Summer RGB orthophoto (governmental, e.g. GUGiK/geoportal) + segmentation | Segment trees/grass from summer aerial RGB in 100–500 m buffer; better scale than Sentinel-2 NDVI  | Medium | High | Not in scope |
| green space per capita | numeric | land cover + population | Park access quality  | Low | Medium | Not in scope |
| distance to green areas | numeric | OSM / land cover | Overlaps with parks but finer  | High | Medium | Implemented |
| air quality (PM10, PM2.5, NO2, O3) | numeric | GIOŚ / Copernicus | Annual/seasonal averages  | Medium | Medium | Not in scope |
| noise (road, tram, rail, aircraft) | numeric | noise maps | Okęcie flight paths matter in parts of Ursynów  | High | Medium | Not in scope |
| flood risk | categorical | ISOK / maps | Mostly Vistula-related, but check local flooding  | Low | Medium | Not in scope |
| local heat exposure / heat island proxy | numeric | 3D shading model + paved/impervious surface share | Combine summer shading/sun exposure from 3D model with paved areas in buffer; better local scale than satellite LST alone  | Medium | High | Not in scope |
| terrain / slope | numeric | DEM | Minor in Ursynów  | Low | Low | Not in scope |
| sunlight hours (building avg) | numeric | LiDAR / 3D | Building-level average; use flat/unit-facing sunlight in Section 1 where available  | Medium | High | Not in scope |
| view quality | ordinal | viewshed / CV | Park/river vs wall vs street  | Medium | High | Not in scope |
| industrial/odour sources | distance | OSM / registers | Nuisance  | Low | Medium | Implemented |
| brownfields / undeveloped land | distance | land cover | Uncertainty and future supply  | Low | Medium | Implemented |
| water bodies | distance | OSM | Recreation, sometimes nuisance  | Low | Medium | Implemented |
| power lines / substations | distance | OSM / maps | Perceived health risk  | Low | Medium | Implemented |
| cemetery proximity | distance | OSM | Cultural preference  | Low | Medium | Implemented |
| perceived safety | ordinal | surveys / crime | Hard to obtain  | Medium | High | Not in scope |

**Status legend:** same as Section 3; `Not in scope` marks features outside this distance/travel-time iteration.

**Implementation notes:** green areas combine parks, gardens, nature reserves, forests, meadows, grass, scrub and grassland into `green_area_distance_m`; open land covers farmland, orchards, vineyards and heath so it does not duplicate the green-area column; industrial sources cover industrial land, works, quarries, waste transfer stations and wastewater plants; brownfields include brownfield and greenfield land; water bodies cover inland water, riverbanks and reservoirs; power features include lines, minor lines and substations; cemeteries include cemeteries and grave yards. All use the same Overpass distance machinery described in Section 3.

## 6. Spatial price context

These are often the strongest predictors after area and location. Compute them with
strict leave-one-out or out-of-fold logic.

| Feature | Type | Source | Notes | Importance | Difficulty |
|---|---|---|---|---|---|
| local median price/m² (KNN, k=5–50) | numeric | RCN | Use only past transactions for time-aware CV  | High | Medium |
| local mean price/m² within radius | numeric | RCN | 250 m, 500 m, 1 km rings  | High | Medium |
| spatial lag (queen/KNN weights) | numeric | RCN | Captures spatial autocorrelation  | High | Medium |
| building-level average price/m² | numeric | RCN (leave-one-out) | Very strong; avoid target leakage  | High | Low |
| street-level average price/m² | numeric | RCN + address parsing | Finer than neighbourhood  | Medium | Medium |
| district/neighbourhood price index | numeric | RCN/GUS | Broad level  | Medium | Medium |
| local price trend | numeric | RCN | 12/24-month change  | High | Medium |
| transaction volume / liquidity | numeric | RCN | Thin markets are noisier  | Medium | Low |
| share of new-build transactions | numeric | RCN | Segment composition  | Medium | Medium |
| price dispersion in area | numeric | RCN | Heterogeneity  | Low | Medium |
| distance-weighted price surface (kriging) | numeric | RCN | Smooth spatial baseline  | Medium | High |
| GWR/local regression coefficients | numeric | RCN | Interpretable spatial variation  | Medium | High |
| count of comparable flats nearby | numeric | RCN | Market depth  | Medium | Medium |
| spatial eigenvectors / Moran eigenmaps | numeric | RCN + contiguity | Captures broad spatial patterns  | Low | High |

## 7. Time and market-cycle features

| Feature | Type | Source | Notes | Importance | Difficulty |
|---|---|---|---|---|---|
| transaction year / month / quarter | categorical | RCN | Captures trends and seasonality  | High | Low |
| months since start of data | numeric | derived | Monotonic time trend  | Medium | Low |
| month-of-year dummies | categorical | derived | Seasonality  | Low | Low |
| NBP reference rate | numeric | NBP | Mortgage affordability  | High | Low |
| WIBOR / mortgage rate | numeric | NBP / banks | Demand channel  | High | Low |
| *(HICP inflation / real price index excluded)* | - | Eurostat / GUS | Already used to build `price_per_sqm_norm`; do not use as predictor with normalized target  | Low | Low |
| construction cost index | numeric | GUS | New-build supply  | Medium | Low |
| housing permits / completions | numeric | GUS | Future supply  | Medium | Low |
| listing supply in area | numeric | portals | Competition  | Medium | High |
| transaction volume in area | numeric | RCN | Demand proxy  | Medium | Low |
| days on market | numeric | listings | Liquidity and pricing errors  | Medium | High |
| number of price revisions | numeric | listings | Seller motivation  | Medium | High |
| Google Trends / search interest | numeric | Google Trends | Demand nowcasting  | Low | Medium |
| policy shocks (e.g. subsidised mortgage programmes) | boolean/event | legislation | Structural breaks  | High | Medium |
| COVID / war / refugee inflows | boolean/event | dates | 2022 demand shock in Warsaw  | High | Medium |
| rental yields | numeric | rental listings | Investment demand  | Medium | High |

## 8. Macro and regional features

| Feature | Type | Source | Notes | Importance | Difficulty |
|---|---|---|---|---|---|
| GDP per capita (Warsaw/Poland) | numeric | GUS / Eurostat | Broad affluence  | Medium | Low |
| average wage | numeric | GUS | Affordability  | Medium | Low |
| unemployment rate | numeric | GUS | Demand  | Medium | Low |
| population growth | numeric | GUS | Long-run demand  | Low | Low |
| internal migration balance | numeric | GUS | Warsaw attracts migrants  | Low | Low |
| housing stock / vacancy | numeric | GUS | Supply  | Low | Medium |
| construction permits and completions | numeric | GUS | Pipeline  | Medium | Low |
| foreign investment / office demand | numeric | commercial data | Job market  | Low | High |
| EU funds / infrastructure investment | numeric | public data | Medium-term  | Low | Medium |
| cost of living | numeric | GUS / Numbeo | Context  | Low | Medium |
| remote-work share | numeric | surveys | Changes location preferences  | Low | Medium |

## 9. Listing, text and image features

Only if listing data (Otodom, Domiporta, etc.) can be collected within their terms of use.

| Feature | Type | Source | Notes | Importance | Difficulty |
|---|---|---|---|---|---|
| asking price | numeric | listings | Compare with transaction price  | High | High |
| asking price / m² | numeric | listings | Negotiation benchmark  | High | High |
| days on market | numeric | listings | Liquidity  | Medium | High |
| number of price changes | numeric | listings | Seller motivation  | Medium | High |
| number of photos | numeric | listings | Marketing effort/quality  | Low | High |
| description length | numeric | listings | Effort signal  | Low | High |
| keyword flags (renovated, view, quiet, balcony, lift, garage, furnished) | boolean | NLP | Cheap and effective  | Medium | High |
| condition keywords | ordinal | NLP | Renovated vs to-renovate  | Medium | High |
| orientation/floor mentioned in text | categorical | NLP | Fills RCN gaps  | Low | High |
| photo brightness / quality | numeric | CV | Presentation quality  | Low | High |
| room layout from floor plans | categorical | CV | Hard but valuable  | Medium | High |
| virtual staging indicator | boolean | CV | May distort perception  | Low | High |
| agent / agency | categorical | listings | Negotiation style  | Low | High |
| portal source | categorical | listings | Selection effects  | Low | High |
| listing views / saves | numeric | portals | Demand signal  | Medium | High |
| transaction-to-asking discount | numeric | matched listings + RCN | Needs address/date matching  | Medium | High |
| duplicate listing detection | boolean | listings | Data cleaning  | Low | High |

## 10. Derived and interaction features

| Feature | Type | Notes | Importance | Difficulty |
|---|---|---|---|---|
| log(area) | numeric | Linearises area effect  | High | Low |
| area × rooms | numeric | Layout interactions  | Medium | Low |
| flat layout (rooms × area bins) | categorical | Deterministic bins of `lok_liczba_izb` × `lok_pow_uzytkowa`; overlaps with rows 29–32 and 262, so keep only for segmentation/simple linear models, not as a separate tree feature  | Low | Low |
| price per room | numeric | Alternative target/normalisation  | Low | Low |
| age × area | numeric | Old large flats behave differently  | Medium | Medium |
| distance × area | numeric | Central small vs peripheral large  | Medium | Medium |
| rooms / area | numeric | Compactness  | Low | Low |
| ancillary / usable area | numeric | Outdoor space premium  | Medium | Low |
| floor × distance to centre | numeric | Views/centrality interaction  | Medium | Medium |
| building ID fixed effects | categorical | Captures unobserved building quality  | High | Medium |
| time fixed effects | categorical | Market cycle  | High | Low |
| district/neighbourhood fixed effects | categorical | Broad price level  | Medium | Low |
| district × time | categorical | Differential trends  | Medium | Medium |
| target encoding of high-cardinality categories | numeric | Fit inside CV folds only  | Medium | Medium |
| H3/hexagon aggregates | numeric | Uniform spatial units for joins  | Medium | Medium |
| street-network centrality / betweenness | numeric | Location within urban graph  | Low | High |
| gravity accessibility to POIs | numeric | Distance-decay amenity access  | Medium | High |
| PCA/clusters of POI counts | numeric | Compact neighbourhood typology  | Low | Medium |
| distance to nearest comparable transaction | numeric | Local market density  | Medium | Medium |

## 11. Data source map

| Source | What it gives | Access | Importance | Difficulty |
|---|---|---|---|---|
| RCN WFS (`ms:lokale`, `ms:budynki`, `ms:dzialki`) | transactions, buildings, parcels | public WFS  | High | Low |
| PRG / GUGiK | administrative and cadastral boundaries | public  | Medium | Low |
| BDOT10k | building footprints, floors, function, land use | public  | High | Medium |
| GUS BDL / Local Data Bank | population, wages, unemployment, construction | public API/CSV  | Medium | Low |
| NSP 2021 census grids | demographics at fine spatial resolution | public | Medium | Medium |
| OpenStreetMap / Overpass | POIs, roads, transit, land use | ODbL  | High | Medium |
| ZTM Warsaw GTFS | stops, routes, frequencies, travel times | public  | Medium | Medium |
| Geoportal / city planning | MPZP, zoning, permits | public  | Medium | Medium |
| NBP | interest rates, housing market reports | public  | High | Low |
| Eurostat | HICP, macro indicators | public API  | Medium | Low |
| GIOŚ / Copernicus | air quality | public  | Medium | Low |
| Noise maps (city/environment) | road, rail, aircraft noise | public  | High | Low |
| Sentinel-2 / Landsat | land cover, heat; coarse NDVI only as fallback | public  | Low | Medium |
| LiDAR / ALS | building height, sunlight, views | public  | High | High |
| Warsaw open data | parking, schools, amenities, transport | public  | Medium | Medium |
| Police statistics | crime | public aggregates  | Medium | Medium |
| Education data (EWD) | school quality | public | Medium | Medium |
| Energy performance certificates | building energy class | partial/public  | Medium | High |
| Otodom / Domiporta / Gratka | listings, asking prices, text, photos | check terms of service  | Medium | High |
| Google Street View / Mapillary | facade condition, street context | check terms  | Medium | High |
| Google Trends | search demand | public aggregates  | Low | Low |

## 12. Modelling caveats

- **Target leakage**: neighbourhood/building aggregates must exclude the current row and
  future transactions. Use out-of-fold encodings and time-aware spatial features.
- **Spatial autocorrelation**: random K-fold overstates performance. Use spatial blocks
  (e.g. H3 hexagons) and an out-of-time test set.
- **Time drift**: Warsaw prices and the transaction mix changed a lot between 2006 and 2026.
  Train on recent years or include time interactions; evaluate on the most recent period.
- **Sample selection**: only notarised transactions are observed; listings and failed
  negotiations are missing. Model applies to transacted flats, not all flats.
- **Market segments**: primary vs secondary, new vs old stock, and garages/parking
  transacted separately can distort price per m².
- **Measurement differences**: usable area definitions vary; RCN area may differ from
  listing area. Check outliers and unit consistency.
- **Address/geocoding quality**: RCN points are building-level; matches to listings and
  POIs can be wrong. Keep a confidence flag.
- **Missing data**: many building attributes are missing for older stock. Use explicit
  "unknown" categories or multiple imputation; avoid dropping too aggressively.
- **Multicollinearity**: area, rooms, and room size are tightly related. Tree models cope,
  linear models need care.
- **Price rounding / nominal vs real**: use inflation-normalised targets (`_norm` columns)
  or include time effects.
- **Data drift and policy shocks**: subsidised mortgage programmes, rate hikes, and the
  2022 refugee inflow are structural breaks; consider event flags.
- **Fairness/ethics**: socio-demographic features can act as proxies for ethnicity or
  other protected characteristics. Use them for analysis with care, not for pricing
  individuals.
- **Legal**: respect portal terms, GDPR, and database rights when collecting listings,
  photos, or personal data.
