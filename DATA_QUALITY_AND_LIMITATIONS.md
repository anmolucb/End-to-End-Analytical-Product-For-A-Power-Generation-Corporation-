# Data quality, source rules, and limitations

## Source roles and mapping

- **GRID-INDIA PSP MOP_E** provides state-level reported values. For Karnataka, Maharashtra, and Tamil Nadu, the pipeline maps energy met (MU), energy shortage (MU), demand met at peak (MW), shortage at peak (MW), drawal schedule (MU), and OD/UD (MU). The source does not report a required-energy field in this state table. The product derives required energy as `reported_energy_met_mu + reported_energy_shortage_mu` and labels the method.
- **GRID-INDIA PSP TimeSeries** supplies all-India 15-minute demand and generation by source. It is national, not state generation.
- **GRID-INDIA PSP IR-Line** supplies line and regional section exchanges. The source sign convention is retained and line rows are not combined into another national net.
- **GRID-INDIA PSP CrossBorder** supplies scheduled country trade. It is stored separately from IR-Line reported exchanges.
- **CEA DGR2** supplies state, plant, and unit generation/outages. It complements PSP and does not claim comprehensive wind/solar outage coverage.
- **IEX DAM** supplies MCP and total weighted MCP. `total_weighted_mcp` maps to the forecast target `target_weighted_market_price_rs_mwh`; it is wholesale DAM price, not retail tariff.

## Dates and coverage

PSP delivery date is taken from the dated source filename; report date is taken from the workbook's reporting date. Keep both because the state sheet says it reports the previous day. IEX delivery date is taken from each daily row, not from the workbook file name. CEA DGR2 report date is taken from its dated report file.

The supplied PSP state position has all three target states for Dec 14–22, 2026. The latest seven consecutive delivery dates are Dec 16–22. CEA DGR2 samples run through Dec 21, so outage context is unavailable for Dec 22. The IEX history has 388 unique daily delivery dates from Dec 1, 2025 through Dec 23, 2026 after overlap resolution.

## Quality and version rules

- Bronze calculates SHA-256 over incoming content. An already-successful identical hash is skipped and logged; a different hash is retained as a new source version.
- Raw source rows, hashes, and timestamps remain in Bronze. Silver preserves source provenance. Gold ranks candidates by ingestion timestamp for the same business key.
- Late older files may be ingested, but the checkpoint remains the greatest successful date.
- Backfill file writes use transactions; failed ingestion is logged and does not advance the checkpoint.
- PSP interval quality counts unique latest-version intervals and requires 96 per report date. Incomplete days remain flagged; no readings are fabricated.
- Gold state power records flag missing required source fields. MCP records flag missing weighted MCP. Outage percentages are null when monitored capacity is zero or missing.
- CEA has state, sector/type, plant and unit totals at multiple hierarchy levels. Gold state outage summaries use only the top-level state-total row; detailed rows remain available in Silver to avoid double counting.
- Missing measures stay null. No absent state, renewable outage, or exchange value is inferred from another source.

## Calculation and model assumptions

- Required state energy is calculated from source-reported met energy plus source-reported shortage. This is a transparent assignment proxy, not an independently reported requirement.
- PSP TimeSeries is labelled instantaneous SCADA MW. The pipeline keeps every original 15-minute row and calculates daily mean MW. It does not apply `SUM(MW * 0.25) / 1000` to claim daily MU until interval-average semantics are confirmed.
- Outage percent is `capacity_under_outage_mw / monitored_capacity_mw * 100`. It describes capacity reported under outage and does not estimate generation lost.
- CEA total state generation is aggregated from plant-level daily actual MU rows only; unit rows and state/type summary rows are not added to plant rows.
- Generation-by-source groups use only deduplicated CEA plant rows and retain an Unspecified category where the report does not identify a type. The supplied CEA sample does not contain wind or solar plant actuals; national PSP wind/solar readings are a separate mean-MW measure.
- The weighted MCP model uses lag 1, lag 7, prior seven-day mean, and day/month calendar features. Lag and rolling values use only dates before the prediction date. Expanding one-step evaluation uses the actual previous-day observation after it would have become available.
- The Ridge model is compared with previous-day and previous-week baselines. MAPE omits any zero actuals from its denominator. The test period is a single historical period and performance may change across market regimes.

## Further accuracy inputs

Potential improvements include demand forecasts, weather, fuel prices, renewable availability, planned and forced outages, and forecast bid/volume information available before the delivery date. These inputs must be timestamped as they were known at forecast time to prevent leakage. The current model does not claim they were collected or evaluated.

## Reproducibility boundary

- The supplied `data/input/` folders contain the workbook samples used for local backfills. The populated DuckDB also contains parsed rows from later on-demand responses.
- The original downloaded response bytes are not archived for PSP delivery date 22 Dec 2026, IEX delivery dates 1-23 Dec 2026, or CEA DGR2 report date 21 Dec 2026.
- Rebuilding Silver and Gold from the supplied populated `data/power.duckdb` is reproducible without a live site. A clean rebuild from workbook files alone will omit those on-demand tail rows. The exact limits and file paths are listed in [`deliverables/DESIGN.md`](deliverables/DESIGN.md).
