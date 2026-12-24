# Data dictionary

All tables are in `data/power.duckdb`. Dates are local report/delivery dates with no timezone conversion. Numeric measure suffixes identify units: `_mu` = million units, `_mw` = megawatts, `_mwh` = megawatt-hours, `_rs_mwh` = rupees per megawatt-hour.

## Silver

| Table | Grain | Main fields and meaning |
|---|---|---|
| `silver.daily_state_power_supply` | Source row × delivery date × state | `delivery_date`, `report_date`, `state`; `reported_energy_met_mu`, `reported_energy_shortage_mu`; `calculated_energy_required_mu` = met + shortage; `max_demand_met_mw`, `shortage_at_max_demand_mw`, `drawal_schedule_mu`, `od_ud_mu`; source file/hash/row and ingestion timestamp. |
| `silver.daily_grid_generation_intervals` | One national 15-minute PSP reading | `report_date`, `interval_time`, demand and source generation categories in MW, `total_generation_mw`, `net_transnational_exchange_mw`, and source lineage. Readings are retained without MU conversion. |
| `silver.daily_grid_generation_quality` | Report date × selected source version | `interval_count`; `quality_status` is `COMPLETE` only when 96 unique intervals are present. |
| `silver.daily_plant_generation` | CEA DGR2 report × state × plant/unit row | `entity_level` distinguishes `PLANT` and `UNIT`; includes sector/type, station/unit, monitored MW, daily program/actual MU, cumulative program/actual MU, and provenance. State aggregate rows are not in this table. |
| `silver.daily_generation_outages` | CEA DGR2 report × state/sector/type/plant/unit row | `entity_level` distinguishes `STATE_TOTAL`, `PLANT`, and `UNIT`; includes monitored/outage MW, outage start, expected sync, remarks, and provenance. Keep these levels separate. |
| `silver.daily_region_power_exchange` | PSP report × regional pair × source line or section total | `row_level` distinguishes `LINE` and `REGION_TOTAL`; records voltage/corridor, max import/export MW, import/export/net MU, report/delivery dates, and lineage. |
| `silver.daily_international_power_exchange` | PSP report × scheduled direction × country/total row | Country or total, import/export schedule direction, ISGS/PPA, bilateral, IDAM, RTM and total MU columns, plus lineage. The net-from-India section is not mixed into scheduled rows. |
| `silver.daily_electricity_market_data` | IEX delivery date × source candidate | Purchase/sell bids, MCV, final scheduled volume, MCP and weighted MCP, quality, file/hash/row lineage. Multiple source candidates are retained here. |
| `silver.latest_daily_electricity_market_data` | Latest candidate per IEX delivery date | View over the latest ingested IEX candidate for each delivery date. |

## Gold

| Table | Grain | Main fields and meaning |
|---|---|---|
| `gold.state_power_overview` | Delivery date × state | Latest source version; required/met/shortage MU, calculated shortage percent, demand and drawal measures, quality, method, and source provenance. |
| `gold.state_generation_overview` | CEA report date by state | Daily actual/program generation summed from selected plant-level rows only; includes plant-row counts, quality, and source files. Values are reported MU. |
| `gold.state_generation_by_source` | CEA report date × state × normalized generation source | Daily actual generation MU summed from deduplicated plant-level rows. Categories: thermal, thermal gas turbine, thermal diesel generator, hydro, nuclear, and unspecified. Unit rows are excluded. |
| `gold.national_generation_mix` | PSP report date | Daily mean MW by reported source category and mean total MW; `quality_status` identifies whether all 96 readings exist. This is not daily generation MU. |
| `gold.generation_outage_overview` | CEA report date × state | State-level monitored and outage MW, calculated outage percent, quality, and source provenance. Uses only the top-level state total. |
| `gold.regional_power_exchanges` | PSP report date × regional pair | Source section import/export/net MU and source sign convention. Does not sum line rows into a second net. |
| `gold.international_power_exchanges` | PSP report date × direction × country/total | Scheduled country and section-total measures, keeping row types separate. |
| `gold.electricity_price_forecasting_data` | IEX delivery date | Latest daily MCP, weighted MCP target, bids/volume fields, quality, and source lineage. |
| `gold.mcp_forecast_predictions` | Walk-forward evaluation date | Actual weighted MCP and predictions from previous-day, previous-week seasonal naive, and Ridge models. |
| `gold.mcp_forecast_evaluation` | Model | Evaluation date range, observation count, MAE, RMSE, MAPE and method. |
| `gold.mcp_forecast_next_day` | One forecast date | Forecast/as-of dates, Ridge and two naive values, model description, and `status='FORECAST'`. |

## Bronze lineage

The current Bronze source tables are `bronze.grid_india_consumption_raw`, `bronze.npp_india_raw`, and `bronze.iex_mcp_raw`. They preserve source file, SHA-256, worksheet, source row, ingestion timestamp, and JSON payload. `bronze.ingestion_log` records success/failure/skips; `bronze.ingestion_checkpoint` stores the monotonic last-successful-date per logical pipeline.
