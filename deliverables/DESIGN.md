# Design answers for the interview

## Product scope

- **Question answered:** How did you choose sources and design the target model?
- **User need:** Compare daily reported electricity met and shortage for Karnataka, Maharashtra, and Tamil Nadu; add generation, outage, exchange, and market-price context without treating unlike measures as one balance.
- **Seven-day window:** PSP delivery dates 16-22 Dec 2026, with one row per state per date.
- **Public sources and why they fit:**
  - [GRID-INDIA daily PSP reports](https://grid-india.in/en/reports/daily-psp-report): direct state energy met, energy shortage, peak demand met, drawal schedule, and OD/UD; also includes national interval readings and grid-exchange reports.
  - [National Power Portal published reports](https://www.npp.gov.in/publishedReports), including CEA DGR2: station-level actual generation and outage fields supplement the state supply position.
  - [IEX DAM market data](https://www.iexindia.com/market-data/day-ahead-market/market-snapshot): daily MCP, weighted MCP, and market-volume inputs for the forecast target. [IEX DAM overview](https://www.iexindia.com/products/day-ahead-market) explains this is a next-day auction market.
- **Target mapping:**

  | Target field | Source field / rule | Unit |
  |---|---|---|
  | `state` | PSP state name, standardized to the three target names | text |
  | `delivery_date` | Date in PSP report filename | date |
  | `report_date` | PSP workbook reporting date | date |
  | `energy_met_mu` | PSP state energy met | MU |
  | `energy_shortage_mu` | PSP state energy shortage | MU |
  | `energy_required_mu` | Calculated as energy met + energy shortage; PSP does not provide this field in the selected state table | MU |
  | `max_demand_met_mw` | PSP maximum demand met | MW |
  | CEA generation | DGR2 plant-level reported actual generation, selected by report date, state, and plant | MU |
  | MCP forecast target | IEX total weighted MCP | Rs/MWh |

## How are Bronze, Silver, and Gold structured?

- **Bronze:** Raw row payloads in `data/power.duckdb`; source file, SHA-256, row number, ingestion time, run log, and checkpoint retained where available.
- **Silver:** Parsed fields with normalized dates and names, explicit units, quality status, hierarchy level, and Bronze lineage. State, plant, unit, line, and section rows stay distinguishable.
- **Gold:** Latest-version analytical tables for state position, generation, outages, exchanges, market history, and forecasts.
- **Grain and anti-double-counting rules:**
  - State position: one selected version per state and delivery date.
  - State generation: sum CEA `PLANT` rows only; do not add unit or state-summary totals on top.
  - State outage: use the CEA top-level `STATE_TOTAL`; keep plant/unit detail in Silver.
  - Regional exchange sections and CrossBorder schedules are separate Gold tables.

## How are data-quality issues handled?

- Keep `report_date` and `delivery_date` separate; the PSP workbook describes the previous day's position.
- Preserve blank values as null. Do not fill an unavailable value from another source.
- Require 96 unique intervals for a complete PSP national interval day; flag incomplete days and retain the readings.
- Keep PSP interval generation as mean instantaneous MW. Do not claim daily MU without confirming interval-average semantics.
- Keep source hashes and report versions. Gold selects the latest ingested candidate for each business key.
- CEA reports include state, plant, and unit hierarchy. Use one appropriate level in each total to avoid duplicate capacity or generation.
- Treat required energy as a **derived proxy**, not as a directly reported requirement.
- Current period result: reported shortage is zero for all three states on all seven selected PSP delivery dates. This is a statement about this sample, not all Indian states or dates.

## How does the pipeline handle reruns, failures, late files, and corrections?

- **Rerun:** SHA-256 match against a successful ingestion is logged as `SKIPPED`; raw rows are not appended again.
- **Correction:** Same business date with changed content gets a new hash and a new Bronze version. Silver retains both; Gold picks the latest ingestion for the state/date key.
- **Failure:** Log `FAILED`; transaction rollback prevents partial file rows; do not advance the checkpoint.
- **Late file:** Accept the older report, but keep the checkpoint at the greatest successful date.
- **Reproducible demonstration:** Run `python scripts/demo_rerun_and_correction.py`. It uses a temporary copy of Bronze, logs an unchanged rerun as skipped, changes one Karnataka PSP source-row payload by 0.10 MU, and runs the actual Silver and Gold builders. Gold changes from 330.28 to 330.38 MU for both met and derived required energy. The project database remains untouched. This is a deterministic source-row fixture, not a corrected live workbook.

## What useful analysis does the data support, and what are its limits?

- Compare daily energy met and reported shortage across the three states; separate energy (MU) from peak power (MW).
- Compare CEA plant generation by source and reported state outage capacity. The supplied CEA sample does not include wind or solar plant actuals; national PSP wind/solar MW remains separate.
- Read regional energy exchanges in MU with the source sign convention; do not infer state flows from regional totals.
- Compare observed IEX weighted MCP with a clearly labelled next-day forecast and historical error scores.
- Dashboard tooltips, date ranges, and quality notes expose units, dates, derived fields, source coverage, and known gaps. The floating dashboard chatbot and CLI agent use the same approved-query agent over Gold; neither executes model-generated SQL.
- CEA outage/generation coverage ends on report date 21 Dec, one report day before the latest PSP delivery date. No causation between outages, shortage, and MCP is claimed.

## What forecasting technique was used?

- **Target:** IEX daily weighted MCP in Rs/MWh; 388 unique dates from 1 Dec 2025 through 23 Dec 2026.
- **Model:** Standardized Ridge regression with lag-1, lag-7, prior seven-day mean, and cyclical weekday/month features.
- **Tuning:** Compare nine alpha values using five chronological `TimeSeriesSplit` folds on the first 70% of dates; select by mean validation MAE. Alpha 10 ranked first, narrowly ahead of alpha 3.
- **Evaluation:** Reserve the later 30% for expanding one-step walk-forward evaluation. Compare Ridge with previous-day and previous-week baselines on the same 115 dates. Ridge MAE/RMSE/MAPE: 430.20 Rs/MWh, 548.95 Rs/MWh, and 10.41%; previous-day MAE: 447.51; previous-week MAE: 697.80.
- **Trade-off:** A small, explainable benchmark fits the available history and is easy to compare. One holdout period does not establish performance in other seasons or market regimes.

## Can extra data improve MCP accuracy?

- Likely useful candidates: demand forecasts, weather, fuel prices, renewable availability, planned/forced outages, and bid/volume forecasts.
- Only use values that would have been known at forecast issue time; otherwise future information leaks into the backtest.
- These inputs are proposed improvements, not data collected or tested in this version.

## Automation and reproducibility boundary

- Local backfills read the supplied files under `data/input/`; on-demand scripts are `grid_india_ingestion.py`, `iex_ingestion.py`, and `npp_india_ingestion.py`.
- **Automation flow:** discover or read source files -> download/parse records -> hash and write Bronze rows plus run log/checkpoint -> rebuild Silver -> rebuild Gold. The same code supports manual runs locally; a scheduler could invoke these scripts later.
- The three local input folders contain 28 workbook samples in total. Bronze also contains parsed rows from on-demand responses.
- **Known reproducibility limit:** Original on-demand response bytes are not archived as source files. A rebuild from the populated DuckDB can reproduce current Gold. A clean rebuild from only the workbook samples will miss the on-demand tail: PSP delivery date 22 Dec, IEX dates 1-23 Dec, and CEA DGR2 report date 21 Dec. This gap is explicit; those parsed rows remain in the supplied DuckDB Bronze tables.
