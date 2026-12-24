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


# ============================================================
# CONFIGURATION
# ============================================================

BASE_DIR = Path(__file__).resolve().parents[1]
INPUT_DIR = BASE_DIR / "data" / "input" / "npp_india"
DB_PATH = BASE_DIR / "data" / "power.duckdb"
SOURCE_NAME = "NPP_INDIA"
TARGET_TABLE = "npp_india_raw"

LOG_DIR = BASE_DIR / "runtime" / "logs"
LOG_DIR.mkdir(parents=True, exist_ok=True)
DB_PATH.parent.mkdir(parents=True, exist_ok=True)
LOG_PATH = LOG_DIR / f"{SOURCE_NAME.lower()}_backfill_{datetime.now():%Y%m%d_%H%M%S_%f}.log"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    handlers=[logging.FileHandler(LOG_PATH, encoding="utf-8"), logging.StreamHandler()],
)
logger = logging.getLogger(__name__)


# ============================================================
# HELPERS
# ============================================================

def calculate_hash(file_path):
    sha256 = hashlib.sha256()
    with file_path.open("rb") as source_file:
        for chunk in iter(lambda: source_file.read(1024 * 1024), b""):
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


# ============================================================
# BACKFILL
# ============================================================

def backfill():
    files = sorted(list(INPUT_DIR.glob("*.xlsx")) + list(INPUT_DIR.glob("*.xls")))
    con = duckdb.connect(str(DB_PATH))
    initialize_tables(con)
    checkpoint_dgr1 = get_checkpoint(con, "NPP_INDIA_DGR1")
    checkpoint_dgr2 = get_checkpoint(con, "NPP_INDIA_DGR2")
    logger.info(
        "NPP_INDIA backfill started; found %s Excel files; DGR1 checkpoint=%s; DGR2 checkpoint=%s",
        len(files), checkpoint_dgr1 or "not set", checkpoint_dgr2 or "not set",
    )
    try:
        for file_path in files:
            file_match = re.match(r"dgr([12])-(\d{4}-\d{2}-\d{2})", file_path.stem, re.IGNORECASE)
            checkpoint_name = None
            report_date = None
            if file_match:
                checkpoint_name = f"NPP_INDIA_DGR{file_match.group(1)}"
                report_date = datetime.strptime(file_match.group(2), "%Y-%m-%d").date()

            file_hash = calculate_hash(file_path)
            run_id = str(uuid.uuid4())
            records_read = 0
            records_inserted = 0
            transaction_started = False

            already_processed = con.execute("""
                SELECT COUNT(*)
                FROM bronze.ingestion_log
                WHERE source_name = ?
                  AND file_hash = ?
                  AND status = 'SUCCESS'
            """, [SOURCE_NAME, file_hash]).fetchone()[0]

            if already_processed:
                # DGR1 and DGR2 have independent report-date checkpoints.
                if checkpoint_name:
                    update_checkpoint(
                        con, checkpoint_name, SOURCE_NAME, report_date, file_path.name
                    )
                insert_ingestion_log(
                    con, str(uuid.uuid4()), SOURCE_NAME, file_path.name, file_hash,
                    report_date, 0, 0, "SKIPPED", None, datetime.now(),
                )
                logger.info("SKIPPED: %s", file_path.name)
                continue

            try:
                sheets = pd.read_excel(file_path, sheet_name=None, dtype=object)
                ingested_at = datetime.now()
                rows = []

                for sheet_name, frame in sheets.items():
                    frame = frame.dropna(how="all")
                    records_read += len(frame)
                    for row_number, row in enumerate(frame.to_dict(orient="records"), start=2):
                        rows.append((
                            file_path.name,
                            file_hash,
                            sheet_name,
                            row_number,
                            ingested_at,
                            serialize_row(row),
                        ))

                records_inserted = len(rows)
                con.execute("BEGIN TRANSACTION")
                transaction_started = True
                if rows:
                    con.executemany(f"""
                        INSERT INTO bronze.{TARGET_TABLE}
                        VALUES (?, ?, ?, ?, ?, ?)
                    """, rows)

                insert_ingestion_log(
                    con, run_id, SOURCE_NAME, file_path.name, file_hash, report_date,
                    records_read, records_inserted, "SUCCESS", None, ingested_at,
                )
                # The file rows, success event and checkpoint commit together.
                if checkpoint_name:
                    update_checkpoint(
                        con,
                        checkpoint_name,
                        SOURCE_NAME,
                        report_date,
                        file_path.name,
                        ingested_at,
                    )
                con.execute("COMMIT")
                transaction_started = False
                logger.info("SUCCESS: %s | Rows: %s", file_path.name, records_inserted)

            except Exception as exc:
                if transaction_started:
                    con.execute("ROLLBACK")
                insert_ingestion_log(
                    con, run_id, SOURCE_NAME, file_path.name, file_hash, report_date,
                    records_read, 0, "FAILED", str(exc), datetime.now(),
                )
                logger.exception("FAILED: %s", file_path.name)
    finally:
        con.close()

    logger.info("NPP_INDIA backfill finished")


if __name__ == "__main__":
    backfill()
