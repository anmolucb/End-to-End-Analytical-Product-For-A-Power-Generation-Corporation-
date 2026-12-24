# State-Level Power Intelligence

This local project stores source records in DuckDB Bronze, builds standardized Silver tables, and produces selected Gold outputs for power supply position, generation, outages, exchanges, and IEX weighted MCP.

Assignment handoff documents are in [`deliverables/`](deliverables/README.md): setup instructions, a short design explanation, example analytical results, and an interactive HTML deck for the recorded walkthrough.

## Setup

From the project root on Windows PowerShell:

```powershell
py -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

The database is `data/power.duckdb`. Source workbooks remain under `data/input/`; run logs are written to `runtime/logs/` with a timestamp in each filename.

## Source choices

- GRID-INDIA PSP is the primary source for the three states' reported energy met, energy shortage, demand, scheduled drawal, and OD/UD. Its interval sheet supplies a separate national grid profile.
- CEA DGR2 complements PSP with plant/unit generation and conventional-unit outage detail. It is not treated as a complete renewable outage inventory.
- IEX DAM provides the daily MCP and total weighted MCP used for the price history and forecast target. Weighted MCP is a wholesale day-ahead market measure, not a retail tariff.

## Build the curated data

The Bronze ingestion/backfill scripts are in `scripts/`. To rebuild Silver and Gold from the Bronze tables already in DuckDB, then evaluate MCP:

```powershell
python scripts/build_silver.py
python scripts/build_gold.py
python scripts/forecast_mcp.py
python scripts/demo_rerun_and_correction.py
```

Each build replaces its derived tables from Bronze, so rerunning it does not append duplicate Silver or Gold rows. Bronze retains file hashes and source rows, including prior versions. Gold chooses the latest ingested source version for a given state and delivery date or IEX delivery date.

The correction demo copies the Bronze data tables into an isolated temporary DuckDB, records an identical rerun as skipped, adds a revised PSP source-row payload with a new hash, and runs the real Silver and Gold builders again. It verifies that Gold selects the corrected energy-met and derived required-energy values, while the working `data/power.duckdb` remains read-only.

## Executive dashboard

Start the local dashboard after building Gold:

```powershell
python scripts/dashboard.py --open
```

It serves at `http://127.0.0.1:8050`. Use the state, delivery-date, and period selectors to explore the state position and CEA period totals. Hover any plotted series to reveal its date, measure, and value. Click **Ask Gridline** in the lower-right corner to open the grounded chatbot, which uses the same approved Gold queries as the CLI agent. **Demo status:** the agent currently uses a local keyword-matching fallback to classify questions. It does not invoke an OpenAI language model in the demonstrated setup. Answers still come from fixed, approved Gold queries. The optional OpenAI intent-classification path exists in code but requires explicit configuration and is not part of this demo. The dashboard also shows weighted MCP history and the next-day forecast, walk-forward model scores, national mean-MW generation, CEA plant-level actual generation in MU, outage trends and MW-day exposure, regional exchanges, CrossBorder schedules, and source coverage notes. Stop the local server with `Ctrl+C` in the terminal. Dashboard sessions write timestamped logs to `runtime/logs/`.

Ingestion and revision rules:

- An identical SHA-256 already logged as successful is skipped and logged as `SKIPPED`.
- A new hash for an existing report date is appended to Bronze. Silver retains version lineage; Gold selects the newest ingested candidate for the same business key.
- A late older report can be added to Bronze, while the high-water checkpoint stays at the greatest successful date.
- Ingestion failures are logged as `FAILED` and do not advance the checkpoint. Backfills use transactions so a failed file does not leave partial raw rows.
- PSP state supply values, CEA plant generation/outages, IEX prices, IR-Line exchanges, and CrossBorder scheduled trades remain separate source measures. The pipeline does not infer state supply from national generation or combine scheduled trades with actual line exchanges.

## Current database outputs

| Layer | Table | Grain / purpose |
|---|---|---|
| Silver | `silver.daily_state_power_supply` | One source state row per PSP file, with report date, delivery date, source values, and lineage. |
| Silver | `silver.daily_grid_generation_intervals` | Original 15-minute all-India PSP readings; no energy conversion is applied. |
| Silver | `silver.daily_grid_generation_quality` | Interval counts and a 96-interval completeness status by report date and file. |
| Silver | `silver.daily_plant_generation` | CEA DGR2 plant and unit generation rows. |
| Silver | `silver.daily_generation_outages` | CEA state, plant, and unit outage rows, explicitly separated by hierarchy. |
| Silver | `silver.daily_region_power_exchange` | IR-Line corridor records and source section totals. |
| Silver | `silver.daily_international_power_exchange` | Country-wise scheduled trade rows and separate section totals. |
| Silver | `silver.daily_electricity_market_data` | IEX daily market rows, retaining competing source versions and lineage. |
| Gold | `gold.state_power_overview` | Latest version by state and delivery date for Karnataka, Maharashtra, and Tamil Nadu. |
| Gold | `gold.state_generation_overview` | CEA daily actual generation summed from plant rows only, by state and report date. |
| Gold | `gold.state_generation_by_source` | CEA daily plant actual MU by state and generation category; no wind/solar categories are present in the supplied CEA sample. |
| Gold | `gold.national_generation_mix` | Descriptive daily mean MW by source from the 15-minute readings. |
| Gold | `gold.generation_outage_overview` | State-total outage capacity and percentage; does not sum state, plant, and unit rows together. |
| Gold | `gold.regional_power_exchanges` | Source section totals by regional pair; source signs are retained. |
| Gold | `gold.international_power_exchanges` | Scheduled imports/exports by country and report total, with row types retained. |
| Gold | `gold.electricity_price_forecasting_data` | Daily observed weighted MCP and IEX market inputs. |
| Gold | `gold.mcp_forecast_evaluation` | Chronological walk-forward MAE, RMSE, and MAPE. |
| Gold | `gold.mcp_forecast_predictions` | Observed and predicted values for evaluation dates. |
| Gold | `gold.mcp_forecast_next_day` | Forecast after the latest observed MCP date, clearly labelled as forecast. |

## Current example results

The PSP state overview has all three states for seven consecutive delivery dates, Dec 16Ã¢â‚¬â€œ22, 2026. Report date remains separate from delivery date. The source reports energy met and energy shortage. Energy required is calculated as their sum and labelled with its derivation; it is not a directly reported measure.

IEX has 396 source candidates from Dec 1, 2025 through Dec 23, 2026 after combining the 12 monthly workbook exports with the 31-day on-demand response; these resolve to 388 unique daily observations. In a one-step expanding walk-forward evaluation from Aug 31 through Dec 23, 2026 (115 forecasts), the models scored:

| Model | MAE (Ã¢â€šÂ¹/MWh) | RMSE (Ã¢â€šÂ¹/MWh) | MAPE |
|---|---:|---:|---:|
| Previous day | 447.51 | 587.73 | 10.93% |
| Seasonal naive, previous week | 697.80 | 892.64 | 17.52% |
| Ridge with standardized lag and calendar features | 430.20 | 548.95 | 10.41% |

The Ridge result is a modest improvement over the previous-day baseline on this period. It does not establish performance across other seasons or market regimes. The current next-day forecast, as of Dec 23, is Ã¢â€šÂ¹5,299.19/MWh for Dec 24; it is not an observed price.

## Interpretation and limitations

- The populated DuckDB retains parsed on-demand Bronze rows, but the original response bytes are not archived for PSP delivery date 22 Dec 2026, IEX dates 1-23 Dec 2026, and CEA DGR2 report date 21 Dec 2026. Rebuilding from the populated database reproduces current Gold; rebuilding from workbook samples alone omits this tail. See `deliverables/DESIGN.md`.
- PSP state values are source-reported energy met, shortage, demand met, drawal schedule, and OD/UD. Calculated required energy equals energy met plus shortage.
- PSP `TimeSeries` is labelled instantaneous SCADA MW. The pipeline preserves all intervals and reports mean MW, but does not multiply by 0.25 to claim daily MU without confirming interval-average semantics.
- CEA DGR2 coverage in the supplied samples ends Dec 21, so outage summaries do not cover the latest PSP delivery day. State-total rows are used for summaries; detailed plant and unit rows remain available in Silver.
- CEA DGR2 does not provide complete renewable outage coverage. PSP grid-level wind and solar generation is separate from CEA conventional-unit outage reporting.
- CrossBorder scheduled trades and IR-Line exchanges are separate measures. Regional corridor totals are preserved with their source sign convention; they are not combined into a national import/export balance.
- MCP is the IEX Day Ahead Market price, not a retail tariff. The forecast uses weighted MCP history and calendar/lag features. Further candidate inputs include forecast demand, weather, fuel prices, renewable availability, outages, and bid/volume forecasts available before delivery.
- IEX workbook report ranges differ from their file names; each daily delivery date is taken from the workbook/API row. Historical Bronze rows retain source file and hash lineage.

## Question-answering agent

Run the constrained QA agent. **For this demo, classification uses local keyword matching; no OpenAI LLM is invoked.** The fallback recognizes a limited set of words and phrases, so paraphrased or unsupported questions may not be understood. Every data lookup uses a fixed SQL template against Gold tables.

```powershell
python scripts/power_qa_agent.py "What is the latest power shortage for Karnataka?"
python scripts/power_qa_agent.py "What is the MCP forecast?"
```

An optional OpenAI intent-classification path is available if `OPENAI_API_KEY` and `POWER_QA_USE_OPENAI=1` are both set; it is not enabled in the supplied demo. Set `POWER_QA_LOCAL_ONLY=1` to force the keyword fallback. Even with the optional model path, the agent accepts no generated SQL: supported intents map to fixed query templates.


