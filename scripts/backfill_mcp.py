
import hashlib
import json
import logging
import re
import uuid
from datetime import date, datetime
from pathlib import Path

import duckdb
import pandas as pd
from ingestion_checkpoints import (
    get_checkpoint,
    initialize_checkpoints,
    initialize_ingestion_log,
    insert_ingestion_log,
    update_checkpoint,
)


# --------------------------------------------------
# CONFIGURATION
# --------------------------------------------------

BASE_DIR = Path(__file__).resolve().parents[1]

INPUT_DIR = BASE_DIR / "data" / "input" / "iex"
DB_PATH = BASE_DIR / "data" / "power.duckdb"
SOURCE_NAME = "IEX"
TARGET_TABLE = "iex_mcp_raw"
CHECKPOINT_NAME = "IEX_MCP"

LOG_DIR = BASE_DIR / "runtime" / "logs"
LOG_DIR.mkdir(parents=True, exist_ok=True)
LOG_PATH = LOG_DIR / f"{SOURCE_NAME.lower()}_backfill_{datetime.now():%Y%m%d_%H%M%S_%f}.log"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    handlers=[logging.FileHandler(LOG_PATH, encoding="utf-8"), logging.StreamHandler()],
)
logger = logging.getLogger(__name__)


# --------------------------------------------------
# DATABASE INITIALIZATION
# --------------------------------------------------

DB_PATH.parent.mkdir(parents=True, exist_ok=True)
INPUT_DIR.mkdir(parents=True, exist_ok=True)

con = duckdb.connect(str(DB_PATH))

con.execute("CREATE SCHEMA IF NOT EXISTS bronze")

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
initialize_checkpoints(con)
initialize_ingestion_log(con)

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


# --------------------------------------------------
# HELPER FUNCTIONS
# --------------------------------------------------

def calculate_hash(file_path):
    sha256 = hashlib.sha256()

    with open(file_path, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            sha256.update(chunk)

    return sha256.hexdigest()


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
    payload = {
        str(column): json_safe(value)
        for column, value in row.items()
    }

    return json.dumps(payload, default=str)


def extract_max_report_date(sheets):
    report_dates = []
    for frame in sheets.values():
        if frame.empty or frame.shape[1] == 0:
            continue
        for value in frame.iloc[:, 0].dropna():
            if isinstance(value, (pd.Timestamp, datetime, date)):
                report_dates.append(value.date() if isinstance(value, datetime) else value)
            elif isinstance(value, str) and re.fullmatch(r"\d{2}[-/]\d{2}[-/]\d{4}", value.strip()):
                parsed = pd.to_datetime(value.strip(), dayfirst=True, errors="coerce")
                if not pd.isna(parsed):
                    report_dates.append(parsed.date())
    return max(report_dates) if report_dates else None


# --------------------------------------------------
# BACKFILL
# --------------------------------------------------

def backfill():

    files = sorted(
        list(INPUT_DIR.glob("*.xlsx"))
        + list(INPUT_DIR.glob("*.xls"))
    )

    checkpoint = get_checkpoint(con, CHECKPOINT_NAME)
    logger.info(
        "IEX backfill started; found %s Excel files; checkpoint=%s",
        len(files), checkpoint or "not set",
    )

    for file_path in files:

        file_hash = calculate_hash(file_path)
        run_id = str(uuid.uuid4())

        # Skip identical files already processed successfully
        already_processed = con.execute("""
            SELECT COUNT(*)
            FROM bronze.ingestion_log
            WHERE source_name = ?
              AND file_hash = ?
              AND status = 'SUCCESS'
        """, [SOURCE_NAME, file_hash]).fetchone()[0]

        if already_processed:
            sheets = pd.read_excel(file_path, sheet_name=None, dtype=object)
            report_date = extract_max_report_date(sheets)
            update_checkpoint(
                con,
                CHECKPOINT_NAME,
                SOURCE_NAME,
                report_date,
                file_path.name,
            )
            insert_ingestion_log(
                con, str(uuid.uuid4()), SOURCE_NAME, file_path.name, file_hash,
                report_date, 0, 0, "SKIPPED", None, datetime.now(),
            )
            logger.info("SKIPPED: %s", file_path.name)
            continue

        records_read = 0
        records_inserted = 0
        transaction_started = False

        try:

            sheets = pd.read_excel(
                file_path,
                sheet_name=None,
                dtype=object
            )
            report_date = extract_max_report_date(sheets)

            ingested_at = datetime.now()

            con.execute("BEGIN TRANSACTION")
            transaction_started = True

            for sheet_name, df in sheets.items():

                df = df.dropna(how="all")

                records_read += len(df)

                rows = []

                for row_number, row in enumerate(
                    df.to_dict(orient="records"),
                    start=2
                ):

                    payload = serialize_row(row)

                    rows.append((
                        file_path.name,
                        file_hash,
                        sheet_name,
                        row_number,
                        ingested_at,
                        payload
                    ))

                if rows:
                    con.executemany("""
                        INSERT INTO bronze.iex_mcp_raw
                        VALUES (?, ?, ?, ?, ?, ?)
                    """, rows)

                    records_inserted += len(rows)

            insert_ingestion_log(
                con, run_id, SOURCE_NAME, file_path.name, file_hash, report_date,
                records_read, records_inserted, "SUCCESS", None, ingested_at,
            )

            # Advance the checkpoint atomically with the successful file load.
            update_checkpoint(
                con, CHECKPOINT_NAME, SOURCE_NAME, report_date, file_path.name, ingested_at
            )

            con.execute("COMMIT")
            transaction_started = False

            logger.info("SUCCESS: %s | Rows: %s", file_path.name, records_inserted)

        except Exception as e:

            if transaction_started:
                con.execute("ROLLBACK")

            insert_ingestion_log(
                con, run_id, SOURCE_NAME, file_path.name, file_hash, report_date,
                records_read, 0, "FAILED", str(e), datetime.now(),
            )

            logger.exception("FAILED: %s | %s", file_path.name, e)

    logger.info("IEX backfill finished")


if __name__ == "__main__":
    try:
        backfill()
    finally:
        con.close()
