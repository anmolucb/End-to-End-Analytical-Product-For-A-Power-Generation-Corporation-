# Example analytical results

These examples were queried from the current local Gold tables in `data/power.duckdb`. Use the supplied populated database to reproduce the exact results. A workbook-only rebuild lacks some original on-demand response files; see [Setup](SETUP.md). Energy required is a calculated proxy, not a directly reported PSP field.

## Seven-day state position

For delivery dates **16–22 Dec 2026**, PSP has one row for each of the three states on each of seven days. Across the three states and seven days:

| State | Calculated required (MU) | Reported met (MU) | Reported shortage (MU) |
|---|---:|---:|---:|
| Karnataka | 2,286.08 | 2,286.08 | 0.00 |
| Maharashtra | 4,021.64 | 4,021.64 | 0.00 |
| Tamil Nadu | 2,769.41 | 2,769.41 | 0.00 |
| **Three-state total** | **9,077.13** | **9,077.13** | **0.00** |

All seven supplied dates show zero reported shortage. This describes only the supplied sample and period; it should not be generalized to other dates. Required is calculated as met plus shortage.

## CEA generation and outages

Across CEA report dates **15–21 Dec 2026**, the selected plant-level actual generation sums to **15,070.30 MU** across the three states:

| CEA source category | Actual generation (MU) |
|---|---:|
| Thermal | 13,613.46 |
| Hydro | 755.54 |
| Nuclear | 474.74 |
| Thermal gas turbine | 199.63 |
| Unspecified | 18.97 |
| Thermal diesel generator | 7.96 |

No wind or solar plant actuals appear in this CEA sample. National PSP wind/solar readings are a separate mean-MW measure and are not combined with these MU totals.

On the latest available CEA outage report, **21 Dec 2026**, reported unavailable capacity was 1,870.70 MW in Karnataka (13.0% of monitored capacity), 6,079.09 MW in Maharashtra (20.0%), and 7,313.08 MW in Tamil Nadu (34.5%). Summing daily state-total outage MW for the seven CEA dates gives **111,447.09 MW-days** of outage exposure. MW-days is accumulated capacity exposure, not a single instantaneous MW value or energy not served.

## Regional exchanges example

For report date **23 Dec 2026**, ER (With NER) records 0.67 MU import and 21.61 MU export. The displayed net is `import - export`, or **−20.94 MU**. The negative sign means the report's export value is larger for this regional pair under the source convention. The table does not identify individual state-level flows.

## MCP forecast evaluation

The IEX series has **388 unique daily observations** from 1 Dec 2025 through 23 Dec 2026. Alpha selection used five time-ordered validation folds on the training portion. Alpha 10 had the lowest mean fold MAE at **367.41 Rs/MWh**; alpha 3 was nearly tied at **367.50 Rs/MWh**. The final walk-forward test contains 115 dates from 31 Aug through 23 Dec 2026:

| Model | MAE (Rs/MWh) | RMSE (Rs/MWh) | MAPE |
|---|---:|---:|---:|
| Ridge, selected alpha 10 | 430.20 | 548.95 | 10.41% |
| Previous day | 447.51 | 587.73 | 10.93% |
| Previous week | 697.80 | 892.64 | 17.52% |

Ridge is modestly better than the previous-day baseline on this test period. The model's forecast for **24 Dec 2026**, based on observations through 23 Dec, was **₹5,299.19/MWh**. That is a forecast, not a realized MCP. Performance on one test window does not establish performance in other seasons or market conditions.

## Reproduce the correction check

Run:

```powershell
python scripts/demo_rerun_and_correction.py
```

The demonstration clones Bronze data tables into a temporary database, logs an identical successful hash as skipped, changes Karnataka's latest PSP energy-met source row by 0.10 MU under a new hash, and runs the real Silver and Gold builders. It checks that Silver retains both versions and Gold selects the corrected energy-met and derived required-energy values. The working `data/power.duckdb` is not modified, and the temporary database is removed when the run exits. The correction is a deterministic source-row fixture based on an existing sample report, not a live website download.
