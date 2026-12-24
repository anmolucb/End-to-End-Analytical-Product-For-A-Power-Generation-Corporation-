
import hashlib
import json
import logging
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

INPUT_DIR = BASE_DIR / "data" / "input" / "grid_india"
DB_PATH = BASE_DIR / "data" / "power.duckdb"
SOURCE_NAME = "GRID_INDIA"
TARGET_TABLE = "grid_india_consumption_raw"
CHECKPOINT_NAME = "GRID_INDIA_PSP"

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
    CREATE TABLE IF NOT EXISTS bronze.grid_india_consumption_raw (
        source_file VARCHAR,
        file_hash VARCHAR,
        sheet_name VARCHAR,
        source_row_number INTEGER,
        ingested_at TIMESTAMP,
        raw_payload JSON
    )
""")
initialize_ingestion_log(con)
initialize_checkpoints(con)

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


def report_date_from_filename(file_path):
    try:
        return datetime.strptime(file_path.name.split("_", 1)[0], "%d.%m.%y").date()
    except ValueError:
        return None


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
        "GRID_INDIA backfill started; found %s Excel files; checkpoint=%s",
        len(files), checkpoint or "not set",
    )

    for file_path in files:

        file_hash = calculate_hash(file_path)
        run_id = str(uuid.uuid4())
        report_date = report_date_from_filename(file_path)

        # Check if identical file was successfully ingested
        already_processed = con.execute("""
            SELECT COUNT(*)
            FROM bronze.ingestion_log
            WHERE source_name = ?
              AND file_hash = ?
              AND status = 'SUCCESS'
        """, [SOURCE_NAME, file_hash]).fetchone()[0]

        if already_processed:
            update_checkpoint(
                con, CHECKPOINT_NAME, SOURCE_NAME, report_date, file_path.name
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
                        INSERT INTO bronze.grid_india_consumption_raw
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

    logger.info("GRID_INDIA backfill finished")


if __name__ == "__main__":
    try:
        backfill()
    finally:
        con.close()
