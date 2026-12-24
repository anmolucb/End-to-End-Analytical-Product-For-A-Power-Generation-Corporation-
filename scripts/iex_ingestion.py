import argparse
import hashlib
import json
import logging
import re
import uuid
from datetime import date, datetime, timedelta
from pathlib import Path

import duckdb
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from ingestion_checkpoints import (
    get_checkpoint,
    initialize_checkpoints,
    initialize_ingestion_log,
    insert_ingestion_log,
    update_checkpoint,
)


# ============================================================
# CONFIGURATION
# ============================================================

BASE_DIR = Path(__file__).resolve().parents[1]
BASE_URL = "https://www.iexindia.com"
REPORT_PATH = "/market-data/day-ahead-market/market-snapshot"
SOURCE_NAME = "IEX"
CHECKPOINT_NAME = "IEX_MCP"

DB_PATH = BASE_DIR / "data" / "power.duckdb"
LOG_DIR = BASE_DIR / "runtime" / "logs"

for folder in (LOG_DIR, DB_PATH.parent):
    folder.mkdir(parents=True, exist_ok=True)

RUN_TIMESTAMP = datetime.now().strftime("%Y%m%d_%H%M%S_%f")
LOG_PATH = LOG_DIR / f"iex_ingestion_{RUN_TIMESTAMP}.log"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    handlers=[logging.FileHandler(LOG_PATH, encoding="utf-8"), logging.StreamHandler()],
)
logger = logging.getLogger(__name__)


# ============================================================
# HTTP SESSION
# ============================================================

def create_session():
    session = requests.Session()
    session.headers.update({
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 Chrome/120 Safari/537.36"
        ),
        "Accept": "*/*",
        "RSC": "1",
        "Referer": BASE_URL + REPORT_PATH,
    })

    retry = Retry(
        total=4,
        connect=4,
        read=4,
        backoff_factor=2,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
    )
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("https://", adapter)
    return session


# ============================================================
# FETCH AND EXTRACT
# ============================================================

def extract_records(response_text):
    decoder = json.JSONDecoder()

    for match in re.finditer(r'"records"\s*:\s*\[', response_text):
        try:
            records, _ = decoder.raw_decode(response_text, match.end() - 1)
            if (
                isinstance(records, list)
                and records
                and isinstance(records[0], dict)
                and (
                    "total_weighted_mcp" in records[0]
                    or "weighted_mcp" in records[0]
                )
            ):
                return records
        except json.JSONDecodeError:
            continue

    raise ValueError(
        "Could not extract daily DAM records. IEX may have changed its "
        "response structure."
    )


def fetch_iex_data(start_date=None, end_date=None):
    if start_date is None and end_date is None:
        params = {
            "interval": "DAILY",
            "dp": "LAST_31_DAYS",
            "showGraph": "false",
            "toDate": "1",
            "fromDate": "1",
        }
        file_label = "LAST_31_DAYS"
    else:
        if start_date is None or end_date is None:
            raise ValueError("Both start_date and end_date are required for a custom date range.")
        if start_date > end_date:
            raise ValueError("Start date cannot be after end date.")

        params = {
            "interval": "DAILY",
            "dp": "SELECT_RANGE",
            "showGraph": "false",
            "fromDate": start_date.strftime("%d-%m-%Y"),
            "toDate": end_date.strftime("%d-%m-%Y"),
        }
        file_label = f"{start_date}_{end_date}"

    logger.info("Requesting IEX DAM data: %s", file_label)
    response = create_session().get(
        BASE_URL + REPORT_PATH,
        params=params,
        timeout=120,
    )
    response.raise_for_status()

    records = extract_records(response.text)
    logger.info("Extracted %s records", len(records))
    source_file = f"iex_dam_{file_label}_{RUN_TIMESTAMP}"
    return records, response.text, source_file


# ============================================================
# BRONZE STORAGE (MATCHES backfill_mcp.py)
# ============================================================

def calculate_hash(response_text):
    return hashlib.sha256(response_text.encode("utf-8")).hexdigest()


def extract_max_record_date(records):
    dates = []
    for record in records:
        value = record.get("date")
        if not isinstance(value, str):
            continue
        for date_format in ("%d-%m-%Y", "%Y-%m-%d"):
            try:
                dates.append(datetime.strptime(value.strip(), date_format).date())
                break
            except ValueError:
                continue
    return max(dates) if dates else None


def initialize_bronze(con):
    con.execute("CREATE SCHEMA IF NOT EXISTS bronze")
    initialize_checkpoints(con)
    con.execute("""
        CREATE TABLE IF NOT EXISTS bronze.iex_mcp_raw (
            source_file VARCHAR,
            file_hash VARCHAR,
            sheet_name VARCHAR,
            source_row_number INTEGER,
            ingested_at TIMESTAMP,
            raw_payload JSON
        )
    """)
    con.execute("""
        CREATE TABLE IF NOT EXISTS bronze.ingestion_log (
            run_id VARCHAR,
            source_name VARCHAR,
            source_file VARCHAR,
            file_hash VARCHAR,
            records_read INTEGER,
            records_inserted INTEGER,
            status VARCHAR,
            error_message VARCHAR,
            ingested_at TIMESTAMP
        )
    """)
    initialize_ingestion_log(con)


def store_bronze(records, response_text, source_file, report_date):
    file_hash = calculate_hash(response_text)
    run_id = str(uuid.uuid4())
    ingested_at = datetime.now()
    con = duckdb.connect(str(DB_PATH))
    initialize_bronze(con)

    try:
        already_processed = con.execute("""
            SELECT COUNT(*)
            FROM bronze.ingestion_log
            WHERE source_name = 'IEX'
              AND file_hash = ?
              AND status = 'SUCCESS'
        """, [file_hash]).fetchone()[0]

        if already_processed:
            update_checkpoint(
                con, CHECKPOINT_NAME, SOURCE_NAME, report_date, source_file
            )
            insert_ingestion_log(
                con, run_id, SOURCE_NAME, source_file, file_hash, report_date,
                len(records), 0, "SKIPPED", None, datetime.now(),
            )
            logger.info("Bronze duplicate skipped: %s", source_file)
            return

        rows = [
            (
                source_file,
                file_hash,
                "daily_records",
                row_number,
                ingested_at,
                json.dumps(record, default=str),
            )
            for row_number, record in enumerate(records, start=1)
        ]

        try:
            con.execute("BEGIN TRANSACTION")
            if rows:
                con.executemany("""
                    INSERT INTO bronze.iex_mcp_raw
                    VALUES (?, ?, ?, ?, ?, ?)
                """, rows)

            insert_ingestion_log(
                con, run_id, SOURCE_NAME, source_file, file_hash, report_date,
                len(records), len(rows), "SUCCESS", None, ingested_at,
            )
            update_checkpoint(
                con, CHECKPOINT_NAME, SOURCE_NAME, report_date, source_file, ingested_at
            )
            con.execute("COMMIT")
            logger.info("Bronze SUCCESS: %s | Rows: %s", source_file, len(rows))
        except Exception as exc:
            con.execute("ROLLBACK")
            insert_ingestion_log(
                con, run_id, SOURCE_NAME, source_file, file_hash, report_date,
                len(records), 0, "FAILED", str(exc), datetime.now(),
            )
            logger.exception("Bronze FAILED: %s", source_file)
            raise
    finally:
        con.close()


# ============================================================
# MAIN PIPELINE
# ============================================================

def main():
    parser = argparse.ArgumentParser(description="IEX DAM daily data ingestion")
    parser.add_argument("--start", type=date.fromisoformat, default=None,
                        help="Custom start date: YYYY-MM-DD")
    parser.add_argument("--end", type=date.fromisoformat, default=None,
                        help="Custom end date: YYYY-MM-DD")
    args = parser.parse_args()

    if (args.start is None) != (args.end is None):
        parser.error("Provide both --start and --end, or neither.")

    logger.info("Starting IEX DAM pipeline")
    try:
        start_date, end_date = args.start, args.end
        if start_date is None and end_date is None:
            with duckdb.connect(str(DB_PATH)) as con:
                checkpoint = get_checkpoint(con, CHECKPOINT_NAME)
            logger.info("IEX MCP checkpoint: %s", checkpoint or "not set")
            if checkpoint is not None:
                # Continue with dates after the last successful delivery date.
                start_date = checkpoint + timedelta(days=1)
                end_date = date.today()
                if start_date > end_date:
                    logger.info("IEX data is current through %s; no new date to request", checkpoint)
                    print(f"IEX data is already current through {checkpoint}.")
                    return

        records, response_text, source_file = fetch_iex_data(start_date, end_date)
        if not records:
            raise RuntimeError("IEX returned no records for the requested date range.")
        report_date = extract_max_record_date(records)
        if report_date is None:
            raise ValueError("Could not find a delivery date in the IEX response records.")
        store_bronze(records, response_text, source_file, report_date)
        print("\nBronze ingestion completed successfully.")
        print("Records fetched:", len(records))
        print("Bronze table: bronze.iex_mcp_raw in", DB_PATH)
        logger.info("IEX DAM pipeline completed successfully")
    except Exception:
        logger.exception("IEX DAM pipeline failed")
        raise


if __name__ == "__main__":
    main()
