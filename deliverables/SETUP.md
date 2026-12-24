# Setup and run instructions

## Requirements

- Windows with PowerShell
- Python available as `py` or `python`
- The supplied source workbooks under `data/input/`

## Install dependencies

Open PowerShell in the project root and run:

```powershell
py -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```

If PowerShell blocks activation, either allow it for the current shell with `Set-ExecutionPolicy -Scope Process Bypass`, or invoke `\.venv\Scripts\python.exe` directly in the commands below.

## Build the local product

If starting from the supplied workbook samples and rebuilding Bronze, run the backfills. They read their respective input folders and skip an identical file hash that was already ingested successfully:

```powershell
python scripts/backfill_consumption.py
python scripts/backfill_mcp.py
python scripts/backfill_npp_india.py
```

Then build the curated layers, refresh the MCP forecast and scores, and run the rerun/correction demonstration:

```powershell
python scripts/build_silver.py
python scripts/build_gold.py
python scripts/forecast_mcp.py
python scripts/demo_rerun_and_correction.py
```

When `data/power.duckdb` already contains Bronze records, start at `build_silver.py`. The correction demo copies Bronze tables to a temporary DuckDB, skips an identical rerun, adds a revised PSP row with a new content hash, and runs the real Silver and Gold builders. It verifies that Gold selects the corrected values and removes the temporary database at exit; it does not modify the project database.

For the exact current analytical window, use the supplied populated `data/power.duckdb`: parsed on-demand rows are present in Bronze. Original on-demand response files for PSP delivery date 22 Dec, IEX dates 1-23 Dec, and CEA DGR2 report date 21 Dec are not archived under `data/input/`. Running the backfills from workbook samples alone will not recreate those tail rows; see [the design and reproducibility note](DESIGN.md#automation-and-reproducibility-boundary).

## Explore the outputs

Start the dashboard:

```powershell
python scripts/dashboard.py --open
```

Open `http://127.0.0.1:8050`. Filter by state and date, change the period window, and hover chart points or info icons for explanations. Use the **Ask Gridline** button in the lower-right corner to open the dashboard chatbot. It calls the same constrained Gold-query agent used by the CLI. Dashboard and pipeline logs are written to `runtime/logs/`.

Optional local question-answering examples:

```powershell
python scripts/power_qa_agent.py "What is the latest power shortage for Karnataka?"
python scripts/power_qa_agent.py "What is the MCP forecast?"
```

The agent reads approved query templates over Gold. OpenAI intent classification is optional; the offline classifier works without an API key.

## Main files and data

- DuckDB database: `data/power.duckdb`
- Input samples: `data/input/grid_india/`, `data/input/iex/`, and `data/input/npp_india/`
- Pipeline code: `scripts/`
- Run logs: `runtime/logs/`
- Table and field definitions: `DATA_DICTIONARY.md`
- Source rules and limitations: `DATA_QUALITY_AND_LIMITATIONS.md`
