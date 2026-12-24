"""Build clean, lineage-aware Silver tables from the existing Bronze JSON rows.

The first slice covers GRID-INDIA state position and 15-minute grid readings,
plus IEX daily market observations. CEA plant/outage parsing will be added once
its report layout is mapped separately.
"""

import json
import logging
import re
from datetime import date, datetime, time
from pathlib import Path

import duckdb
import pandas as pd


BASE_DIR = Path(__file__).resolve().parents[1]
DB_PATH = BASE_DIR / "data" / "power.duckdb"
LOG_DIR = BASE_DIR / "runtime" / "logs"
LOG_DIR.mkdir(parents=True, exist_ok=True)
LOG_PATH = LOG_DIR / f"silver_build_{datetime.now():%Y%m%d_%H%M%S_%f}.log"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    handlers=[logging.FileHandler(LOG_PATH, encoding="utf-8"), logging.StreamHandler()],
)
logger = logging.getLogger(__name__)

TARGET_STATES = {"KARNATAKA": "Karnataka", "MAHARASHTRA": "Maharashtra", "TAMIL NADU": "Tamil Nadu"}


def insert_records(con, table_name, rows, placeholder_count):
    """Bulk-load parsed records as one DuckDB operation rather than row by row."""
    if not rows:
        return
    frame = pd.DataFrame.from_records(rows)
    temp_name = "_silver_load_frame"
    con.register(temp_name, frame)
    con.execute(f"INSERT INTO {table_name} SELECT * FROM {temp_name}")
    con.unregister(temp_name)


def parse_date(value):
    """Accept Excel date objects and the date formats used by these reports."""
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if value is None:
        return None
    value = str(value).strip()
    for fmt in ("%d-%b-%Y", "%d-%m-%Y", "%Y-%m-%d", "%d.%m.%y"):
        try:
            return datetime.strptime(value, fmt).date()
        except ValueError:
            pass
    return None


def parse_number(value):
    """Convert report numbers while preserving blanks and dash markers as null."""
    if value is None or (isinstance(value, str) and value.strip() in {"", "-", "—"}):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    try:
        return float(str(value).replace(",", "").strip())
    except ValueError:
        return None


def psp_file_delivery_date(source_file):
    match = re.match(r"(\d{2}\.\d{2}\.\d{2})_", source_file)
    return datetime.strptime(match.group(1), "%d.%m.%y").date() if match else None


def psp_report_date(rows):
    # MOP_E's reporting date is a workbook cell and is distinct from delivery day.
    for row in rows:
        if row["sheet_name"] != "MOP_E":
            continue
        payload = row["payload"]
        for value in payload.values():
            parsed = parse_date(value)
            if parsed:
                return parsed
    return None


def parse_datetime(value):
    """Parse timestamps serialized from CEA Excel cells without inventing dates."""
    if isinstance(value, datetime):
        return value
    if not value:
        return None
    text = str(value).strip()
    for fmt in ("%Y-%m-%dT%H:%M:%S", "%d/%m/%Y %H:%M:%S", "%d-%m-%Y %H:%M:%S"):
        try:
            return datetime.strptime(text, fmt)
        except ValueError:
            pass
    return None


def build(con):
    con.execute("CREATE SCHEMA IF NOT EXISTS silver")

    psp = con.execute("""
        SELECT source_file, file_hash, sheet_name, source_row_number,
               ingested_at, raw_payload
        FROM bronze.grid_india_consumption_raw
        ORDER BY source_file, sheet_name, source_row_number
    """).fetchall()
    psp_rows = [
        {"source_file": f, "file_hash": h, "sheet_name": s,
         "source_row_number": n, "ingested_at": ing, "payload": json.loads(raw)}
        for f, h, s, n, ing, raw in psp
    ]

    # State rows come from the state section of MOP_E; columns follow the source's
    # published order, retained here alongside the original row number and hash.
    state_records = []
    by_file = {}
    for row in psp_rows:
        by_file.setdefault(row["source_file"], []).append(row)
    for source_file, rows in by_file.items():
        delivery_date = psp_file_delivery_date(source_file)
        report_date = psp_report_date(rows)
        for row in rows:
            if row["sheet_name"] != "MOP_E":
                continue
            payload = row["payload"]
            state = str(payload.get("Unnamed: 1") or "").strip()
            if state.upper() not in TARGET_STATES:
                continue
            energy_met = parse_number(payload.get("Unnamed: 4"))
            shortage_mu = parse_number(payload.get("Unnamed: 8"))
            shortage_mw = parse_number(payload.get("Unnamed: 3"))
            state_records.append((
                delivery_date, report_date, TARGET_STATES[state.upper()],
                parse_number(payload.get("Unnamed: 2")), shortage_mw,
                energy_met, shortage_mu, parse_number(payload.get("Unnamed: 5")),
                parse_number(payload.get("Unnamed: 6")),
                energy_met + shortage_mu if energy_met is not None and shortage_mu is not None else None,
                "calculated_from_energy_met_plus_shortage" if energy_met is not None and shortage_mu is not None else "missing_source_value",
                source_file, row["file_hash"], row["source_row_number"], row["ingested_at"],
            ))

    con.execute("DROP TABLE IF EXISTS silver.daily_state_power_supply")
    con.execute("""
        CREATE TABLE silver.daily_state_power_supply (
            delivery_date DATE, report_date DATE, state VARCHAR,
            max_demand_met_mw DOUBLE, shortage_at_max_demand_mw DOUBLE,
            reported_energy_met_mu DOUBLE, reported_energy_shortage_mu DOUBLE,
            drawal_schedule_mu DOUBLE, od_ud_mu DOUBLE,
            calculated_energy_required_mu DOUBLE, required_value_method VARCHAR,
            source_file VARCHAR, file_hash VARCHAR, source_row_number INTEGER,
            ingested_at TIMESTAMP
        )
    """)
    insert_records(con, "silver.daily_state_power_supply", state_records, 15)

    # Keep every 15-minute row at its original interval grain. Do not aggregate
    # MW into MU here until interval completeness/semantics have been validated.
    interval_records = []
    for source_file, rows in by_file.items():
        for row in rows:
            if row["sheet_name"] != "TimeSeries":
                continue
            p = row["payload"]
            clock = p.get("Date of Reporting:")
            if not isinstance(clock, str) or not re.fullmatch(r"\d{1,2}:\d{2}", clock.strip()):
                continue
            report_date = None
            for candidate in p.values():
                report_date = parse_date(candidate)
                if report_date:
                    break
            if report_date is None:
                # Date appears in a column heading in the sheet, often only on the
                # header row; use the file's report-date cell as the fallback.
                report_date = psp_report_date(rows)
            # Column 14 carries a date only in the source heading, not per row.
            values = [parse_number(p.get(f"Unnamed: {i}")) for i in range(2, 14)]
            values.append(parse_number(p.get("Unnamed: 15")))
            interval_records.append((
                report_date, clock.strip(), *values, source_file, row["file_hash"],
                row["source_row_number"], row["ingested_at"],
            ))
    con.execute("DROP TABLE IF EXISTS silver.daily_grid_generation_intervals")
    con.execute("""
        CREATE TABLE silver.daily_grid_generation_intervals (
            report_date DATE, interval_time VARCHAR,
            demand_met_mw DOUBLE, storage_demand_mw DOUBLE,
            nuclear_mw DOUBLE, wind_mw DOUBLE, solar_mw DOUBLE, hydro_mw DOUBLE,
            gas_mw DOUBLE, thermal_mw DOUBLE, storage_generation_mw DOUBLE,
            other_generation_mw DOUBLE, net_demand_met_mw DOUBLE,
            total_generation_mw DOUBLE, net_transnational_exchange_mw DOUBLE,
            source_file VARCHAR, file_hash VARCHAR, source_row_number INTEGER,
            ingested_at TIMESTAMP
        )
    """)
    insert_records(con, "silver.daily_grid_generation_intervals", interval_records, 19)
    con.execute("""
        CREATE OR REPLACE VIEW silver.daily_grid_generation_quality AS
        WITH latest AS (
            SELECT * EXCLUDE (version_rank) FROM (
                SELECT *, ROW_NUMBER() OVER (
                    PARTITION BY report_date, interval_time
                    ORDER BY ingested_at DESC, source_file DESC
                ) AS version_rank
                FROM silver.daily_grid_generation_intervals
            ) WHERE version_rank = 1
        )
        SELECT report_date, source_file, COUNT(*) AS interval_count,
               CASE WHEN COUNT(*) = 96 THEN 'COMPLETE' ELSE 'INCOMPLETE_INTERVALS' END AS quality_status
        FROM latest
        GROUP BY report_date, source_file
    """)

    # IEX exports have summary rows above the data header. Only rows whose first
    # column parses as a date become observations; weighted MCP maps to source col 6.
    iex = con.execute("""
        SELECT source_file, file_hash, source_row_number, ingested_at, raw_payload
        FROM bronze.iex_mcp_raw
        ORDER BY source_file, source_row_number
    """).fetchall()
    market_records = []
    for source_file, file_hash, row_no, ingested_at, raw in iex:
        p = json.loads(raw)
        # Backfill workbooks use Unnamed columns because their report header is
        # several rows down; the on-demand API already stores normalized keys.
        live_api_row = "date" in p
        delivery_date = parse_date(p.get("date") if live_api_row else p.get("Unnamed: 0"))
        if delivery_date is None:
            continue
        source_value = lambda live_key, workbook_key: p.get(live_key) if live_api_row else p.get(workbook_key)
        weighted_mcp = parse_number(source_value("total_weighted_mcp", "Unnamed: 6"))
        market_records.append((
            delivery_date, parse_number(source_value("purchase_bid", "Unnamed: 1")),
            parse_number(source_value("sell_bid", "Unnamed: 2")),
            parse_number(source_value("mcv", "Unnamed: 3")),
            parse_number(source_value("final_scheduled_volume", "Unnamed: 4")),
            parse_number(source_value("mcp", "Unnamed: 5")),
            weighted_mcp, source_file, file_hash, row_no, ingested_at,
            "PASS" if weighted_mcp is not None else "MISSING_WEIGHTED_MCP",
        ))
    con.execute("DROP TABLE IF EXISTS silver.daily_electricity_market_data")
    con.execute("""
        CREATE TABLE silver.daily_electricity_market_data (
            delivery_date DATE, purchase_bid_mwh DOUBLE, sell_bid_mwh DOUBLE,
            mcv_mwh DOUBLE, final_scheduled_volume_mwh DOUBLE,
            mcp_rs_mwh DOUBLE, weighted_mcp_rs_mwh DOUBLE,
            source_file VARCHAR, file_hash VARCHAR, source_row_number INTEGER,
            ingested_at TIMESTAMP, quality_status VARCHAR
        )
    """)
    insert_records(con, "silver.daily_electricity_market_data", market_records, 12)

    # Resolve overlapping IEX versions deterministically for downstream use while
    # retaining every raw candidate in the Silver table with lineage.
    con.execute("""
        CREATE OR REPLACE VIEW silver.latest_daily_electricity_market_data AS
        SELECT * EXCLUDE (version_rank) FROM (
            SELECT *, ROW_NUMBER() OVER (
                PARTITION BY delivery_date ORDER BY ingested_at DESC, source_file DESC
            ) AS version_rank
            FROM silver.daily_electricity_market_data
        ) WHERE version_rank = 1
    """)

    # DGR2 is hierarchical: state totals, plant totals, and unit details can all
    # describe the same capacity. Preserve that level rather than summing all rows.
    npp = con.execute("""
        SELECT source_file, file_hash, source_row_number, ingested_at, raw_payload
        FROM bronze.npp_india_raw
        WHERE lower(source_file) LIKE 'dgr2-%'
        ORDER BY source_file, source_row_number
    """).fetchall()
    logger.info("Loaded %s CEA Bronze rows for %s DGR2 files", len(npp), len({row[0] for row in npp}))
    plant_records = []
    outage_records = []
    npp_by_file = {}
    for record in npp:
        npp_by_file.setdefault(record[0], []).append(record)
    for source_file, rows in npp_by_file.items():
        logger.info("Parsing CEA report %s (%s source rows)", source_file, len(rows))
        match = re.match(r"dgr2-(\d{4}-\d{2}-\d{2})", source_file, re.IGNORECASE)
        report_date = parse_date(match.group(1)) if match else None
        current_state = None
        current_sector = None
        current_type = None
        for _, file_hash, row_no, ingested_at, raw in rows:
            # CEA rows inherit state, sector, and generation type from preceding
            # heading rows, so restore that hierarchy in original workbook order.
            payload = json.loads(raw)
            first = str(payload.get("Unnamed: 0") or "").strip()
            first_upper = first.upper()
            state_lookup = {value.upper(): value for value in TARGET_STATES.values()}
            if first_upper in state_lookup:
                current_state = state_lookup[first_upper]
                current_sector = None
                current_type = None
                continue
            if first_upper.startswith("SECTOR:"):
                current_sector = str(payload.get("Unnamed: 4") or "").strip() or None
                continue
            if first_upper.startswith("TYPE:"):
                current_type = str(payload.get("Unnamed: 4") or "").strip() or None
                continue
            if current_state is None:
                continue

            entity_level = None
            station_name = None
            unit_number = None
            if first_upper == "STATE TOTAL":
                entity_level = "STATE_TOTAL"
                station_name = current_state
            elif first_upper == "UNIT":
                entity_level = "UNIT"
                unit_number = str(payload.get("Unnamed: 2") or "").strip() or None
            elif first and not first_upper.startswith(("REGION", "ALL INDIA")):
                entity_level = "PLANT"
                station_name = first
            if entity_level is None:
                continue

            capacity = parse_number(payload.get("Unnamed: 7"))
            today_program = parse_number(payload.get("Unnamed: 8"))
            today_actual = parse_number(payload.get("Unnamed: 9"))
            cumulative_program = parse_number(payload.get("Unnamed: 10"))
            cumulative_actual = parse_number(payload.get("Unnamed: 11"))
            outage_capacity = parse_number(payload.get("Unnamed: 13"))
            outage_date = parse_datetime(payload.get("Unnamed: 14"))
            expected_sync = parse_datetime(payload.get("Unnamed: 16"))
            remarks = payload.get("Unnamed: 17")
            remarks = str(remarks).strip() if remarks is not None else None
            if remarks == "":
                remarks = None

            if entity_level in {"PLANT", "UNIT"} and any(
                value is not None for value in (capacity, today_program, today_actual)
            ):
                plant_records.append((
                    report_date, current_state, current_sector, current_type,
                    station_name, unit_number, entity_level, capacity,
                    today_program, today_actual, cumulative_program,
                    cumulative_actual, source_file, file_hash, row_no, ingested_at,
                ))
            if entity_level in {"STATE_TOTAL", "PLANT", "UNIT"} and any(
                value is not None for value in
                (outage_capacity, outage_date, expected_sync, remarks)
            ):
                outage_records.append((
                    report_date, current_state, current_sector, current_type,
                    station_name, unit_number, entity_level, capacity,
                    outage_capacity, outage_date, expected_sync, remarks,
                    source_file, file_hash, row_no, ingested_at,
                ))

    con.execute("DROP TABLE IF EXISTS silver.daily_plant_generation")
    con.execute("""
        CREATE TABLE silver.daily_plant_generation (
            report_date DATE, state VARCHAR, sector VARCHAR, generation_type VARCHAR,
            power_station VARCHAR, unit_number VARCHAR, entity_level VARCHAR,
            monitored_capacity_mw DOUBLE, today_program_mu DOUBLE,
            today_actual_mu DOUBLE, cumulative_program_mu DOUBLE,
            cumulative_actual_mu DOUBLE, source_file VARCHAR, file_hash VARCHAR,
            source_row_number INTEGER, ingested_at TIMESTAMP
        )
    """)
    insert_records(con, "silver.daily_plant_generation", plant_records, 16)

    con.execute("DROP TABLE IF EXISTS silver.daily_generation_outages")
    con.execute("""
        CREATE TABLE silver.daily_generation_outages (
            report_date DATE, state VARCHAR, sector VARCHAR, generation_type VARCHAR,
            power_station VARCHAR, unit_number VARCHAR, entity_level VARCHAR,
            monitored_capacity_mw DOUBLE, capacity_under_outage_mw DOUBLE,
            outage_start TIMESTAMP, expected_sync TIMESTAMP, remarks VARCHAR,
            source_file VARCHAR, file_hash VARCHAR, source_row_number INTEGER,
            ingested_at TIMESTAMP
        )
    """)
    insert_records(con, "silver.daily_generation_outages", outage_records, 16)

    # Keep IR-Line corridor rows and CrossBorder schedules in separate Silver
    # tables: corridor exchanges and scheduled international trade are distinct.
    corridor_records = []
    crossborder_records = []
    for source_file, rows in by_file.items():
        report_date = psp_report_date(rows)
        delivery_date = psp_file_delivery_date(source_file)
        active_corridor = None
        active_trade_section = None
        for row in rows:
            p = row["payload"]
            if row["sheet_name"] == "IR-Line":
                first = p.get("INTER-REGIONAL EXCHANGES")
                if isinstance(first, str) and first.strip().lower().startswith("import/export of"):
                    active_corridor = first.strip().replace("Import/Export of ", "", 1)
                    continue
                line_number = parse_number(first)
                line_name = p.get("Unnamed: 2")
                section_total = (
                    isinstance(first, str) and first.strip() and
                    parse_number(p.get("Unnamed: 9")) is not None and line_name is None
                )
                if line_number is not None or section_total:
                    corridor_records.append((
                        delivery_date, report_date, active_corridor,
                        "LINE" if line_number is not None else "REGION_TOTAL",
                        int(line_number) if line_number is not None else None,
                        p.get("Unnamed: 1"), line_name,
                        str(p.get("Unnamed: 3")) if p.get("Unnamed: 3") is not None else None,
                        parse_number(p.get("Unnamed: 4")), parse_number(p.get("Unnamed: 5")),
                        parse_number(p.get("Unnamed: 6")), parse_number(p.get("Unnamed: 7")),
                        parse_number(p.get("Unnamed: 9")), source_file, row["file_hash"],
                        row["source_row_number"], row["ingested_at"],
                    ))
            elif row["sheet_name"] == "CrossBorder":
                label = str(p.get("Unnamed: 0") or "").strip()
                upper = label.upper()
                if upper.startswith("EXPORT FROM INDIA"):
                    active_trade_section = "SCHEDULED_EXPORT_FROM_INDIA"
                    continue
                if upper.startswith("IMPORT BY INDIA"):
                    active_trade_section = "SCHEDULED_IMPORT_TO_INDIA"
                    continue
                # Net-from-India rows use a different sign and actual-exchange
                # meaning, so they do not enter scheduled-trade records.
                if upper.startswith("NET FROM INDIA"):
                    active_trade_section = None
                    continue
                if active_trade_section is None or not label:
                    continue
                if label.startswith("Country"):
                    continue
                row_type = "TOTAL" if label.startswith("Total ") else "COUNTRY"
                crossborder_records.append((
                    report_date, active_trade_section, row_type, label,
                    parse_number(p.get("Unnamed: 1")), parse_number(p.get("Unnamed: 3")),
                    parse_number(p.get("Unnamed: 4")), parse_number(p.get("Unnamed: 5")),
                    parse_number(p.get("Unnamed: 6")), parse_number(p.get("Unnamed: 7")),
                    parse_number(p.get("Unnamed: 9")), parse_number(p.get("Unnamed: 10")),
                    parse_number(p.get("Unnamed: 12")), source_file, row["file_hash"],
                    row["source_row_number"], row["ingested_at"],
                ))

    con.execute("DROP TABLE IF EXISTS silver.daily_region_power_exchange")
    con.execute("""
        CREATE TABLE silver.daily_region_power_exchange (
            delivery_date DATE, report_date DATE, regional_pair VARCHAR,
            row_level VARCHAR, line_number INTEGER, voltage_level VARCHAR,
            line_details VARCHAR, circuit_count VARCHAR,
            max_import_mw DOUBLE, max_export_mw DOUBLE, import_mu DOUBLE,
            export_mu DOUBLE, net_mu DOUBLE, source_file VARCHAR,
            file_hash VARCHAR, source_row_number INTEGER, ingested_at TIMESTAMP
        )
    """)
    insert_records(con, "silver.daily_region_power_exchange", corridor_records, 17)

    con.execute("DROP TABLE IF EXISTS silver.daily_international_power_exchange")
    con.execute("""
        CREATE TABLE silver.daily_international_power_exchange (
            report_date DATE, schedule_direction VARCHAR, row_type VARCHAR,
            country_or_total VARCHAR, isgs_ppa_mu DOUBLE, bilateral_total_mu DOUBLE,
            collective_idam_iex_mu DOUBLE, collective_idam_pxil_mu DOUBLE,
            collective_idam_hpx_mu DOUBLE, rtm_iex_mu DOUBLE, rtm_pxil_mu DOUBLE,
            rtm_hpx_mu DOUBLE, total_scheduled_mu DOUBLE, source_file VARCHAR,
            file_hash VARCHAR, source_row_number INTEGER, ingested_at TIMESTAMP
        )
    """)
    insert_records(con, "silver.daily_international_power_exchange", crossborder_records, 17)

    logger.info(
        "Silver build complete: state=%s, intervals=%s, IEX=%s, CEA plants=%s, outages=%s, corridors=%s, cross-border=%s",
        len(state_records), len(interval_records), len(market_records),
        len(plant_records), len(outage_records), len(corridor_records),
        len(crossborder_records),
    )


def main():
    logger.info("Starting Silver build from DuckDB Bronze tables")
    with duckdb.connect(str(DB_PATH)) as con:
        build(con)
    logger.info("Silver build finished; log=%s", LOG_PATH)


if __name__ == "__main__":
    main()
