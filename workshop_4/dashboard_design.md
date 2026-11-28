# Workshop 4 — Dashboard Design

Two separate Dash apps on top of the Gold layer. They share `dashboard/common.py` (header, palette, card and
figure styling, Gold file loader) and nothing else. Both read **only** the newest
`datalake_gold/<kind>_YYYYMMDD_HHMMSS.parquet` with `pd.read_parquet`; the file name and the Gold run time are
printed in the header of each page.

| | Governance | Storytelling |
| --- | --- | --- |
| File | `dashboard/governance_app.py` | `dashboard/storytelling_app.py` |
| URL | http://localhost:8050 | http://localhost:8051 |
| Reader | data team (Workshop 1 role: pipeline owner) | emergency-management analyst (Workshop 1 functional user) |
| Question | Can the Gold numbers be trusted right now? | Has a storm like this one happened before, and what did it do next? |
| Gold table | `governance_*.parquet` (KPI id, dimension, scope, value, target, status) | `storytelling_*.parquet` (section, storm, item, metric, value, text) |
| Refresh | every 5 min (`dcc.Interval`) and **Refresh** button | same |

## Shared standards

* **Header** on both pages: project name, page title, subtitle, team, topic, *Data last updated* (Gold
  `computed_at_utc`) and the Gold file name. A yellow banner appears when the committed sample is shown
  (empty lake) and a red one when no Gold file exists.
* **Every chart** has a title, axis titles, a legend when there is more than one series, and a
  `Source: … KPI/section …, run YYYYMMDD_HHMMSS` note under the plot (`common.style_figure`). Empty charts say why
  (`common.empty_figure`) instead of showing blank axes.
* **Colour.** Okabe–Ito palette, safe for the common forms of colour blindness. Status: ok `#009E73` (green), warn
  `#E69F00` (orange), fail `#D55E00` (vermillion), descriptive/info `#8C8C8C` (grey). Sources: IBTrACS `#0072B2`,
  GDACS `#CC79A7`. GDACS alert levels keep their official names with the same green/orange/red. Similarity bands
  use one blue hue from dark (high) to light (low), so the order reads without a legend. Colour is never the only
  cue: status is also written in the table cells and the band is written next to each bar.
* **Layout.** Bootstrap grid (Dash Bootstrap Components, FLATLY theme). Cards in rows of six on wide screens, two
  per row on small ones; charts in 7/5, 8/4 or 4/4/4 columns. Nothing is wider than the viewport, so there is no
  horizontal scroll at 1920×1080; only the KPI table scrolls inside its own panel if needed.
* **Interaction.** Plotly hover on every mark, zoom/pan from the mode bar, legend click to hide a series,
  dropdown and checkbox filters, a storm selector, click-to-highlight on the similarity chart, native sort and
  filter in the KPI table. The map does not zoom with the mouse wheel, so the page scrolls normally over it.

## Governance dashboard (port 8050)

| # | Component | Gold source | Guide requirement | User story |
| --- | --- | --- | --- | --- |
| G1 | Six KPI cards: records in the current Silver view (E5), completeness of required fields (100 − mean C1 on required fields), cross-batch duplicate rate (U1), schema compliance (F1), lowest extraction success (C3), count of KPI values by status | E5, C1, U1, F1, C3, all | KPI summary cards (records, null rate, duplicate rate, schema compliance) | US-07 |
| G2 | **Null rate per field**, horizontal bars per source, sorted with the most incomplete field at the top; filters: source, *only fields with missing values*, *hide fields the source never publishes* | C1 (`source/field`) | null-rate bar chart ordered by severity | US-07 |
| G3 | KPI values by quality dimension and status (stacked bars) | all KPIs | overview of thresholds | US-07 |
| G4 | **Records stored in Bronze per day and source** (grouped bars) | E3 (`source/day`) | volume over time per source | US-02, US-07 |
| G5 | **Outlier rate per numeric field** | V10 (new in Workshop 4) | outlier rate per numeric field | US-07 |
| G6 | **KPI table**: KPI, dimension, indicator, scope, value, unit, target, status, detail; failing rows first; status cells coloured; native filter and sort; 15 rows per page | all KPIs | table with values and thresholds | US-07 |

Design decisions:

* **Structural vs real nulls.** GDACS never publishes `track_type`, current wind or motion; IBTrACS never publishes
  alert fields. Those pairs are 100 % null by design and filled the first version of G2 with full-length bars,
  hiding the real gaps. They are now hidden by default (the note under the chart says how many) and can be shown
  with the checkbox. With the filter on, the only real gap in the live data is `storm_name` (GDACS events without
  a name).
* **Descriptive KPIs** (status `info`) are grey on purpose: they have no threshold and must not look like a pass.
* **The table, not the cards, is the reference.** Cards summarise; every value on the page can be traced to a row
  of G6 by its KPI id.

## Storytelling dashboard (port 8051)

The page reads top to bottom as a briefing, from the situation to the detail. Section titles are questions in
plain language.

| # | Section / component | Gold section(s) | Guide component (sentiment example → our topic) | User story |
| --- | --- | --- | --- | --- |
| S0 | Storm selector (active storms first) | `current_status` | filter interaction | US-01 |
| S1 | **What is the storm doing now?** — six cards: wind now with category, strongest so far with basin percentile, heading and speed, GDACS alert, last best-track position and time, new records in 24 h | `current_status`, `basin_climatology`, `whats_new` | KPI header | US-01, US-06 |
| S2 | **In one paragraph** — the Gold narrative | `narrative` | narrative card | all |
| S3a | **Map** of the current track (black, star at the last fix) and the tracks of the five analogs, with the matching point of each | `intensity_track`, `analog_tracks` | (added: geographic view) | US-03, US-05 |
| S3b | **The 5 most similar past storms** — SAS bars, darker = more similar, band written on the bar; click a bar to highlight that storm on S3a and S4a | `analogs` | top keywords → top-5 analogs by SAS | US-03 |
| S4a | **Wind compared with past look-alikes** — current wind vs hours before now, analog wind vs hours from their matching point; shaded 0–72 h area labelled *what the past storms did next (not a forecast)*; Saffir–Simpson reference lines | `intensity_track`, `analog_tracks` | trend line | US-05 |
| S4b | **Wind change 48 h after the match**, one bar per analog, orange = strengthened, blue = weakened, *reached land* noted | `analog_outcomes` | — | US-05 |
| S5a | **Alert level** donut of the storms in the GDACS feed (latest episode of each) | `gdacs_alerts` | sentiment donut → alert-level donut | US-01 |
| S5b | **Peak wind by source** (IBTrACS vs GDACS) with the time difference between their last updates | `source_comparison` | source comparison | US-04 |
| S5c | **Observations per day for each storm** (stacked) | `intensity_track` | volume activity | US-02 |

Design decisions:

* **Not a forecast, said three times**: in the narrative, on the shaded area of S4a and in the footer. The analog
  method describes resemblance (Workshop 1); the page must not be read as a prediction.
* **Aligning the curves at the matching point** (0 h) is what makes the comparison readable: the left half shows how
  well the past storms resemble the current one, the right half what they did afterwards.
* **Map view.** The first version used `fitbounds`, which showed the whole world for XAVIER because its track
  crosses the 180° meridian. The view is now computed from the track points unwrapped around the newest fix
  (`map_view`), which works in every basin.
* **Wording for the functional user**: knots and Saffir–Simpson categories (known to the user), compass headings
  instead of degrees, "similarity score" instead of "SAS", no internal ids on the page.

## Tests

`tests/test_dashboards.py` (runs in the dashboard image; skipped where Dash is not installed) copies the newest
committed Gold sample to a temporary folder, builds both layouts, calls every callback for every storm and both
filter settings, and checks that every chart with data has a title and a source note. Result on 28 Nov 2026:
4 passed.
