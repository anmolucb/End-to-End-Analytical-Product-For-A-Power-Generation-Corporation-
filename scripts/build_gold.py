"""Build the first analytics-ready Gold output from Silver state power data."""

import logging
from datetime import datetime
from pathlib import Path

import duckdb


BASE_DIR = Path(__file__).resolve().parents[1]
DB_PATH = BASE_DIR / "data" / "power.duckdb"
LOG_DIR = BASE_DIR / "runtime" / "logs"
LOG_DIR.mkdir(parents=True, exist_ok=True)
LOG_PATH = LOG_DIR / f"gold_build_{datetime.now():%Y%m%d_%H%M%S_%f}.log"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    handlers=[logging.FileHandler(LOG_PATH, encoding="utf-8"), logging.StreamHandler()],
)
logger = logging.getLogger(__name__)


def main():
    logger.info("Building Gold state power overview")
    with duckdb.connect(str(DB_PATH)) as con:
        con.execute("CREATE SCHEMA IF NOT EXISTS gold")
        # A corrected source version replaces its older record by delivery date
        # and state, while the chosen row keeps the file hash and row provenance.
        con.execute("""
            CREATE OR REPLACE TABLE gold.state_power_overview AS
            WITH ranked AS (
                SELECT *, ROW_NUMBER() OVER (
                    PARTITION BY delivery_date, state
                    ORDER BY ingested_at DESC, source_file DESC
                ) AS version_rank
                FROM silver.daily_state_power_supply
            ), selected AS (
                SELECT * EXCLUDE (version_rank)
                FROM ranked
                WHERE version_rank = 1
            )
            SELECT
                delivery_date,
                report_date,
                state,
                calculated_energy_required_mu AS energy_required_mu,
                reported_energy_met_mu AS energy_met_mu,
                reported_energy_shortage_mu AS energy_shortage_mu,
                CASE
                    WHEN calculated_energy_required_mu > 0
                     AND reported_energy_shortage_mu IS NOT NULL
                    THEN 100.0 * reported_energy_shortage_mu /
                         calculated_energy_required_mu
                    ELSE NULL
                END AS calculated_shortage_pct,
                max_demand_met_mw,
                shortage_at_max_demand_mw,
                drawal_schedule_mu,
                od_ud_mu,
                CASE
                    WHEN calculated_energy_required_mu IS NULL
                      OR reported_energy_met_mu IS NULL
                      OR reported_energy_shortage_mu IS NULL
                    THEN 'INCOMPLETE_REQUIRED_FIELDS'
                    ELSE 'PASS'
                END AS quality_status,
                required_value_method,
                source_file,
                file_hash,
                source_row_number,
                ingested_at
            FROM selected
        """)
        # DGR2 repeats STATE TOTAL rows at state, sector, and type levels. Use
        # only the top state row for state summaries; retain detail in Silver.
        con.execute("""
            CREATE OR REPLACE TABLE gold.generation_outage_overview AS
            WITH ranked AS (
                SELECT *, ROW_NUMBER() OVER (
                    PARTITION BY report_date, state
                    ORDER BY ingested_at DESC, source_file DESC
                ) AS version_rank
                FROM silver.daily_generation_outages
                WHERE entity_level = 'STATE_TOTAL'
                  AND sector IS NULL AND generation_type IS NULL
            )
            SELECT report_date, state, monitored_capacity_mw,
                capacity_under_outage_mw AS outage_capacity_mw,
                CASE WHEN monitored_capacity_mw > 0
                    THEN 100.0 * capacity_under_outage_mw / monitored_capacity_mw
                    ELSE NULL END AS outage_capacity_pct,
                CASE WHEN monitored_capacity_mw > 0
                    THEN 'PASS' ELSE 'ZERO_OR_MISSING_MONITORED_CAPACITY' END AS quality_status,
                source_file, file_hash, source_row_number, ingested_at
            FROM ranked WHERE version_rank = 1
        """)

        # CEA reports generation in MU at plant and unit levels. Sum only plant
        # rows so each station is counted once; keep unit detail in Silver.
        con.execute("""
            CREATE OR REPLACE TABLE gold.state_generation_overview AS
            WITH ranked AS (
                SELECT *, ROW_NUMBER() OVER (
                    PARTITION BY report_date, state, sector, generation_type, power_station
                    ORDER BY ingested_at DESC, source_file DESC
                ) AS version_rank
                FROM silver.daily_plant_generation
                WHERE entity_level = 'PLANT'
            ), selected AS (
                SELECT * EXCLUDE (version_rank) FROM ranked WHERE version_rank = 1
            )
            SELECT report_date, state,
                SUM(today_actual_mu) AS reported_plant_generation_mu,
                SUM(today_program_mu) AS reported_plant_program_mu,
                COUNT(*) AS plant_rows,
                COUNT(today_actual_mu) AS plant_rows_with_actual,
                CASE WHEN COUNT(today_actual_mu) = COUNT(*)
                     THEN 'PASS' ELSE 'MISSING_PLANT_ACTUAL' END AS quality_status,
                STRING_AGG(DISTINCT source_file, ', ' ORDER BY source_file) AS source_files
            FROM selected
            GROUP BY report_date, state
        """)
        # Keep CEA's source categories visible. This report sample has no wind or
        # solar plant rows, so those sources are not manufactured as zero values.
        con.execute("""
            CREATE OR REPLACE TABLE gold.state_generation_by_source AS
            WITH ranked AS (
                SELECT *, ROW_NUMBER() OVER (
                    PARTITION BY report_date, state, sector, generation_type, power_station
                    ORDER BY ingested_at DESC, source_file DESC
                ) AS version_rank
                FROM silver.daily_plant_generation
                WHERE entity_level = 'PLANT'
            ), selected AS (
                SELECT * EXCLUDE (version_rank) FROM ranked WHERE version_rank = 1
            )
            SELECT report_date, state,
                CASE
                    WHEN generation_type = 'THERMAL' THEN 'Thermal'
                    WHEN generation_type = 'THER (GT)' THEN 'Thermal gas turbine'
                    WHEN generation_type = 'THER (DG)' THEN 'Thermal diesel generator'
                    WHEN generation_type = 'HYDRO' THEN 'Hydro'
                    WHEN generation_type = 'NUCLEAR' THEN 'Nuclear'
                    ELSE 'Unspecified'
                END AS generation_source,
                SUM(today_actual_mu) AS reported_actual_generation_mu,
                COUNT(*) AS plant_rows,
                COUNT(today_actual_mu) AS plant_rows_with_actual,
                CASE WHEN COUNT(today_actual_mu) = COUNT(*)
                     THEN 'PASS' ELSE 'MISSING_PLANT_ACTUAL' END AS quality_status,
                STRING_AGG(DISTINCT source_file, ', ' ORDER BY source_file) AS source_files
            FROM selected
            GROUP BY report_date, state, generation_source
        """)

        # TimeSeries values are labelled as instantaneous SCADA MW readings.
        # Publish descriptive daily mean MW, and do not convert to MU without
        # confirming interval-average semantics from the source owner.
        con.execute("""
            CREATE OR REPLACE TABLE gold.national_generation_mix AS
            WITH daily AS (
                SELECT report_date,
                    AVG(nuclear_mw) AS nuclear_avg_mw,
                    AVG(wind_mw) AS wind_avg_mw,
                    AVG(solar_mw) AS solar_avg_mw,
                    AVG(hydro_mw) AS hydro_avg_mw,
                    AVG(gas_mw) AS gas_avg_mw,
                    AVG(thermal_mw) AS thermal_avg_mw,
                    AVG(other_generation_mw) AS other_avg_mw,
                    AVG(total_generation_mw) AS total_avg_mw,
                    COUNT(*) AS interval_count
                FROM (
                    SELECT * EXCLUDE (version_rank) FROM (
                        SELECT *, ROW_NUMBER() OVER (
                            PARTITION BY report_date, interval_time
                            ORDER BY ingested_at DESC, source_file DESC
                        ) AS version_rank
                        FROM silver.daily_grid_generation_intervals
                    ) WHERE version_rank = 1
                )
                GROUP BY report_date
            )
            SELECT report_date, interval_count, total_avg_mw,
                nuclear_avg_mw, wind_avg_mw, solar_avg_mw, hydro_avg_mw,
                gas_avg_mw, thermal_avg_mw, other_avg_mw,
                CASE WHEN interval_count = 96 THEN 'DESCRIPTIVE_15MIN_MEAN_MW'
                     ELSE 'INCOMPLETE_INTERVALS' END AS quality_status,
                'MW means only; daily MU not derived from instantaneous readings' AS measure_note
            FROM daily
        """)

        # Keep the observed weighted MCP and its source fields ready for the
        # forecasting module; feature construction and predictions are separate.
        con.execute("""
            CREATE OR REPLACE TABLE gold.electricity_price_forecasting_data AS
            SELECT delivery_date, purchase_bid_mwh, sell_bid_mwh, mcv_mwh,
                   final_scheduled_volume_mwh, mcp_rs_mwh,
                   weighted_mcp_rs_mwh AS target_weighted_market_price_rs_mwh,
                   quality_status, source_file, file_hash, source_row_number,
                   ingested_at
            FROM silver.latest_daily_electricity_market_data
        """)
        # Regional totals come directly from section-total rows. Corridor line
        # rows remain available in Silver and are not summed into another net.
        con.execute("""
            CREATE OR REPLACE TABLE gold.regional_power_exchanges AS
            WITH ranked AS (
                SELECT *, ROW_NUMBER() OVER (
                    PARTITION BY report_date, regional_pair, row_level
                    ORDER BY ingested_at DESC, source_file DESC
                ) AS version_rank
                FROM silver.daily_region_power_exchange
                WHERE row_level = 'REGION_TOTAL'
            )
            SELECT delivery_date, report_date, regional_pair,
                   import_mu, export_mu, net_mu,
                   'SOURCE_SECTION_TOTAL; preserve source sign convention' AS measure_note,
                   source_file, file_hash, source_row_number
            FROM ranked WHERE version_rank = 1
        """)
        # Country schedules and their report totals stay distinguishable to avoid
        # adding country rows to totals or mixing imports with exports.
        con.execute("""
            CREATE OR REPLACE TABLE gold.international_power_exchanges AS
            WITH ranked AS (
                SELECT *, ROW_NUMBER() OVER (
                    PARTITION BY report_date, schedule_direction, row_type, country_or_total
                    ORDER BY ingested_at DESC, source_file DESC
                ) AS version_rank
                FROM silver.daily_international_power_exchange
            )
            SELECT report_date, schedule_direction, row_type, country_or_total,
                   isgs_ppa_mu, bilateral_total_mu, collective_idam_iex_mu,
                   collective_idam_pxil_mu, collective_idam_hpx_mu, rtm_iex_mu,
                   rtm_pxil_mu, rtm_hpx_mu, total_scheduled_mu,
                   source_file, file_hash, source_row_number
            FROM ranked WHERE version_rank = 1
        """)
        row_count = con.execute("SELECT COUNT(*) FROM gold.state_power_overview").fetchone()[0]
        date_span = con.execute("""
            SELECT MIN(delivery_date), MAX(delivery_date), COUNT(DISTINCT delivery_date)
            FROM gold.state_power_overview
        """).fetchone()
    logger.info("Gold state overview rows=%s coverage=%s", row_count, date_span)
    logger.info("Gold build finished; log=%s", LOG_PATH)


if __name__ == "__main__":
    main()
