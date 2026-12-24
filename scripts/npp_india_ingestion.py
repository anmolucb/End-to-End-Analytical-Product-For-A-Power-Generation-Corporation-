import hashlib
import json
import logging
import uuid
from datetime import date, datetime, timedelta
from io import BytesIO
from pathlib import Path

import duckdb
import pandas as pd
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
BASE_URL = "https://npp.gov.in/public-reports/cea/daily/dgr"
DB_PATH = BASE_DIR / "data" / "power.duckdb"
LOG_DIR = BASE_DIR / "runtime" / "logs"

SOURCE_NAME = "NPP_INDIA"
TARGET_TABLE = "npp_india_raw"
REPORT_NUMBER = 2
MAX_LOOKBACK_DAYS = 10
CHECKPOINT_NAME = "NPP_INDIA_DGR2"

DB_PATH.parent.mkdir(parents=True, exist_ok=True)
LOG_DIR.mkdir(parents=True, exist_ok=True)

RUN_TIMESTAMP = datetime.now().strftime("%Y%m%d_%H%M%S_%f")
LOG_PATH = LOG_DIR / f"npp_india_ingestion_{RUN_TIMESTAMP}.log"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    handlers=[logging.FileHandler(LOG_PATH, encoding="utf-8"), logging.StreamHandler()],
)
logger = logging.getLogger(__name__)


# ============================================================
# HTTP SESSION AND REPORT URL
# ============================================================

def create_session():
    session = requests.Session()
    session.headers.update({
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 Chrome/120 Safari/537.36"
        ),
        "Accept": "*/*",
        "Referer": "https://npp.gov.in/dgrReports",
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


def build_report_url(report_date):
    folder_date = report_date.strftime("%d-%m-%Y")
    filename_date = report_date.strftime("%Y-%m-%d")
    filename = f"dgr{REPORT_NUMBER}-{filename_date}.xls"
    url = f"{BASE_URL}/{folder_date}/{filename}"
    return url, filename


def is_valid_xls(content):
    return content.startswith(b"\xD0\xCF\x11\xE0")


# ============================================================
# BRONZE DATABASE STORAGE (MATCHES backfill_npp_india.py)
# ============================================================

def json_safe(value):
    if value is None:
        return None
    if isinstance(value, (pd.Timestamp, datetime, date)):
        return value.isoformat()
    if pd.isna(value):
        return None
    if hasattr(value, "item"):
        return value.item()
    return value


def serialize_row(row):
    payload = {str(column): json_safe(value) for column, value in row.items()}
    return json.dumps(payload, default=str)


def initialize_tables(con):
    con.execute("CREATE SCHEMA IF NOT EXISTS bronze")
    initialize_checkpoints(con)
    con.execute(f"""
        CREATE TABLE IF NOT EXISTS bronze.{TARGET_TABLE} (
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


def store_report(report_date, filename, content):
    file_hash = hashlib.sha256(content).hexdigest()
    run_id = str(uuid.uuid4())
    ingested_at = datetime.now()
    records_read = 0
    transaction_started = False

    con = duckdb.connect(str(DB_PATH))
    initialize_tables(con)
    try:
        already_processed = con.execute("""
            SELECT COUNT(*)
            FROM bronze.ingestion_log
            WHERE source_name = ?
              AND file_hash = ?
              AND status = 'SUCCESS'
        """, [SOURCE_NAME, file_hash]).fetchone()[0]

        if already_processed:
            update_checkpoint(
                con, CHECKPOINT_NAME, SOURCE_NAME, report_date, filename
            )
            insert_ingestion_log(
                con, run_id, SOURCE_NAME, filename, file_hash, report_date,
                len(records), 0, "SKIPPED", None, datetime.now(),
            )
            logger.info("SKIPPED: %s (identical file hash already ingested)", filename)
            return

        sheets = pd.read_excel(BytesIO(content), sheet_name=None, dtype=object)
        rows = []
        for sheet_name, frame in sheets.items():
            frame = frame.dropna(how="all")
            records_read += len(frame)
            for row_number, row in enumerate(frame.to_dict(orient="records"), start=2):
                rows.append((
                    filename,
                    file_hash,
                    sheet_name,
                    row_number,
                    ingested_at,
                    serialize_row(row),
                ))

        con.execute("BEGIN TRANSACTION")
        transaction_started = True
        if rows:
            con.executemany(f"""
                INSERT INTO bronze.{TARGET_TABLE}
                VALUES (?, ?, ?, ?, ?, ?)
            """, rows)

        insert_ingestion_log(
            con, run_id, SOURCE_NAME, filename, file_hash, report_date,
            records_read, len(rows), "SUCCESS", None, ingested_at,
        )
        update_checkpoint(
            con, CHECKPOINT_NAME, SOURCE_NAME, report_date, filename, ingested_at
        )
        con.execute("COMMIT")
        transaction_started = False
        logger.info(
            "SUCCESS: %s | Report date: %s | Rows: %s",
            filename,
            report_date,
            len(rows),
        )
    except Exception as exc:
        if transaction_started:
            con.execute("ROLLBACK")
        insert_ingestion_log(
            con, run_id, SOURCE_NAME, filename, file_hash, report_date,
            records_read, 0, "FAILED", str(exc), datetime.now(),
        )
        logger.exception("FAILED: %s", filename)
        raise
    finally:
        con.close()


# ============================================================
# FIND AND INGEST THE LATEST AVAILABLE REPORT
# ============================================================

def ingest_latest_report():
    session = create_session()
    candidate_date = date.today() - timedelta(days=1)

    with duckdb.connect(str(DB_PATH)) as con:
        checkpoint = get_checkpoint(con, CHECKPOINT_NAME)

    if checkpoint is not None:
        # A saved checkpoint changes the search from a rolling lookback to forward catch-up.
        logger.info("NPP DGR2 checkpoint: %s; searching forward from next date", checkpoint)
        first_new_date = checkpoint + timedelta(days=1)
        if first_new_date > candidate_date:
            logger.info("NPP DGR2 is current through %s", checkpoint)
            return None
        candidate_dates = [
            first_new_date + timedelta(days=offset)
            for offset in range((candidate_date - first_new_date).days + 1)
        ]
    else:
        logger.info("NPP DGR2 checkpoint is not set; searching the last %s days", MAX_LOOKBACK_DAYS)
        candidate_dates = [
            candidate_date - timedelta(days=offset)
            for offset in range(MAX_LOOKBACK_DAYS)
        ]

    found_report = None
    for report_date in candidate_dates:
        url, filename = build_report_url(report_date)
        logger.info("Checking NPP DGR2 report for %s", report_date)

        try:
            response = session.get(url, timeout=60)
            if response.status_code == 404:
                logger.info("Not published for %s; checking previous date", report_date)
                continue
            response.raise_for_status()

            content = response.content
            if not is_valid_xls(content):
                raise ValueError(f"Response for {filename} is not a valid XLS workbook.")

            logger.info(
                "Downloaded %s bytes for %s | SHA256: %s",
                len(content),
                filename,
                hashlib.sha256(content).hexdigest(),
            )
            store_report(report_date, filename, content)
            found_report = filename
            if checkpoint is None:
                return filename

        except requests.RequestException:
            logger.exception("Request failed for NPP DGR2 report dated %s", report_date)
            raise

    if found_report is not None:
        return found_report
    if checkpoint is not None:
        logger.info("No newly published DGR2 files found after checkpoint %s", checkpoint)
        return None
    raise RuntimeError(
        f"No valid NPP DGR{REPORT_NUMBER} report found in the last "
        f"{MAX_LOOKBACK_DAYS} calendar days."
    )


def main():
    logger.info("NPP India on-demand DGR2 ingestion started")
    try:
        filename = ingest_latest_report()
        if filename is None:
            print("NPP DGR2 is already current; no new report was ingested.")
            return
        print("\nNPP India Bronze ingestion completed.")
        print("Report:", filename)
        print("DuckDB table: bronze.npp_india_raw")
        print("Database:", DB_PATH)
        print("Run log:", LOG_PATH)
        logger.info("NPP India on-demand DGR2 ingestion finished")
    except Exception:
        logger.exception("NPP India on-demand DGR2 ingestion failed")
        raise


if __name__ == "__main__":
    main()
