"""Run an isolated Bronze-to-Silver-to-Gold rerun and correction demonstration.

The demo clones Bronze tables into a temporary DuckDB, records an unchanged
rerun as skipped, adds a revised PSP source-row payload with a new SHA-256, and
runs the project's real Silver and Gold builders against that temporary DB.
The working data/power.duckdb is opened read-only and is never modified.
"""

import hashlib
import json
import logging
import uuid
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb

import build_gold
import build_silver
from ingestion_checkpoints import (
    initialize_checkpoints,
    insert_ingestion_log,
    update_checkpoint,
)


BASE_DIR = Path(__file__).resolve().parents[1]
DB_PATH = BASE_DIR / "data" / "power.duckdb"
LOG_DIR = BASE_DIR / "runtime" / "logs"
LOG_DIR.mkdir(parents=True, exist_ok=True)
LOG_PATH = LOG_DIR / f"rerun_correction_demo_{datetime.now():%Y%m%d_%H%M%S_%f}.log"

logger = logging.getLogger("rerun_correction_demo")
logger.setLevel(logging.INFO)
logger.propagate = False
formatter = logging.Formatter("%(asctime)s %(levelname)s %(message)s")
file_handler = logging.FileHandler(LOG_PATH, encoding="utf-8")
file_handler.setFormatter(formatter)
stream_handler = logging.StreamHandler()
stream_handler.setFormatter(formatter)
logger.addHandler(file_handler)
logger.addHandler(stream_handler)


def canonical_payload_bytes(rows):
    """Represent the revised source rows as stable bytes for the demo hash."""
    return json.dumps(
        rows, sort_keys=True, separators=(",", ":"), default=str
    ).encode("utf-8")


def clone_bronze(source_path, demo_path):
    """Copy all Bronze tables through DuckDB, avoiding a live file copy."""
    escaped_source = str(source_path).replace("'", "''")
    with duckdb.connect(str(demo_path)) as con:
        con.execute(f"ATTACH '{escaped_source}' AS source_db (READ_ONLY)")
        tables = con.execute("""
            SELECT table_name
            FROM information_schema.tables
            WHERE table_catalog='source_db' AND table_schema='bronze'
              AND table_type='BASE TABLE'
            ORDER BY table_name
        """).fetchall()
        if not tables:
            raise RuntimeError("The source database has no Bronze tables to clone")
        con.execute("CREATE SCHEMA IF NOT EXISTS bronze")
        copied_tables = []
        for (table_name,) in tables:
            # Recreate the checkpoint table through its initializer so its
            # primary-key constraint survives; CTAS would drop that constraint.
            if table_name == "ingestion_checkpoint":
                continue
            # Table names come from DuckDB's catalog, not user input.
            quoted_name = '"' + table_name.replace('"', '""') + '"'
            con.execute(
                f"CREATE TABLE bronze.{quoted_name} AS "
                f"SELECT * FROM source_db.bronze.{quoted_name}"
            )
            copied_tables.append(table_name)
        con.execute("DETACH source_db")
        initialize_checkpoints(con)
    return copied_tables


def log_identical_rerun(con, source_file, file_hash, report_date, ingested_at):
    """Record the same successful content as skipped, matching real rerun rules."""
    already_successful = con.execute("""
        SELECT COUNT(*) FROM bronze.ingestion_log
        WHERE source_name='GRID_INDIA' AND file_hash=? AND status='SUCCESS'
    """, [file_hash]).fetchone()[0]
    if not already_successful:
        raise RuntimeError("Expected the selected source hash to exist as a success")
    insert_ingestion_log(
        con, str(uuid.uuid4()), "GRID_INDIA", source_file, file_hash,
        report_date, 0, 0, "SKIPPED", None, ingested_at,
    )
    logger.info("RERUN: unchanged SHA-256 was skipped; no Bronze rows inserted")


def append_corrected_source_version(con, source_file, original_hash, state, row_number):
    """Append a corrected source-row version and update log/checkpoint metadata."""
    original_rows = con.execute("""
        SELECT sheet_name, source_row_number, raw_payload
        FROM bronze.grid_india_consumption_raw
        WHERE source_file=? AND file_hash=?
        ORDER BY sheet_name, source_row_number
    """, [source_file, original_hash]).fetchall()
    if not original_rows:
        raise RuntimeError("Could not load the selected PSP Bronze source version")

    revised_rows = []
    old_energy_met = None
    new_energy_met = None
    for sheet_name, source_row_number, raw_payload in original_rows:
        payload = json.loads(raw_payload) if isinstance(raw_payload, str) else dict(raw_payload)
        if sheet_name == "MOP_E" and source_row_number == row_number:
            if str(payload.get("Unnamed: 1") or "").strip().upper() != state.upper():
                raise RuntimeError("The selected Bronze row does not match the target state")
            old_energy_met = float(str(payload["Unnamed: 4"]).replace(",", ""))
            new_energy_met = round(old_energy_met + 0.10, 2)
            payload["Unnamed: 4"] = new_energy_met
        revised_rows.append({
            "sheet_name": sheet_name,
            "source_row_number": source_row_number,
            "payload": payload,
        })
    if old_energy_met is None:
        raise RuntimeError("Could not locate the state energy row to revise")

    corrected_hash = hashlib.sha256(canonical_payload_bytes(revised_rows)).hexdigest()
    if corrected_hash == original_hash:
        raise RuntimeError("The corrected content unexpectedly has the original hash")
    report_date = con.execute("""
        SELECT report_date FROM gold.state_power_overview
        WHERE state=? AND source_file=? AND file_hash=?
        ORDER BY ingested_at DESC LIMIT 1
    """, [state, source_file, original_hash]).fetchone()[0]
    if report_date is None:
        raise RuntimeError("Could not find the original PSP report date")

    ingested_at = datetime.now()
    rows_to_insert = [
        (
            source_file,
            corrected_hash,
            item["sheet_name"],
            item["source_row_number"],
            ingested_at,
            json.dumps(item["payload"], sort_keys=True, default=str),
        )
        for item in revised_rows
    ]
    con.execute("BEGIN TRANSACTION")
    try:
        con.executemany("""
            INSERT INTO bronze.grid_india_consumption_raw
            VALUES (?, ?, ?, ?, ?, ?)
        """, rows_to_insert)
        insert_ingestion_log(
            con, str(uuid.uuid4()), "GRID_INDIA", source_file, corrected_hash,
            report_date, len(rows_to_insert), len(rows_to_insert), "SUCCESS", None,
            ingested_at,
        )
        update_checkpoint(
            con, "GRID_INDIA_PSP", "GRID_INDIA", report_date,
            source_file, ingested_at,
        )
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise

    logger.info(
        "CORRECTION: new Bronze version recorded; %s energy met changed %.2f -> %.2f MU; sha256=%s",
        state, old_energy_met, new_energy_met, corrected_hash,
    )
    return corrected_hash, old_energy_met, new_energy_met, report_date


def run_builders(demo_db_path):
    """Run the same project Silver and Gold entry points against the demo DB."""
    build_silver.DB_PATH = demo_db_path
    build_gold.DB_PATH = demo_db_path
    build_silver.main()
    build_gold.main()


def main():
    state = "Karnataka"
    with TemporaryDirectory(prefix="power_correction_demo_", dir=BASE_DIR / "runtime") as temp_dir:
        demo_db_path = Path(temp_dir) / "power_demo.duckdb"
        bronze_tables = clone_bronze(DB_PATH, demo_db_path)
        logger.info(
            "Created isolated demo DuckDB; copied Bronze data tables: %s; initialized a fresh demo checkpoint",
            ", ".join(bronze_tables),
        )

        run_builders(demo_db_path)
        with duckdb.connect(str(demo_db_path)) as con:
            source_row = con.execute("""
                SELECT delivery_date, report_date, source_file, file_hash,
                       source_row_number, energy_met_mu, energy_required_mu
                FROM gold.state_power_overview
                WHERE state=?
                ORDER BY delivery_date DESC LIMIT 1
            """, [state]).fetchone()
            if source_row is None:
                raise RuntimeError(f"No Gold row found for {state}")
            delivery_date, report_date, source_file, file_hash, row_number, before_met, before_required = source_row

            # First demonstration step: a byte-identical successful source rerun.
            log_identical_rerun(
                con, source_file, file_hash, report_date, datetime.now()
            )

            # Second step: a revised copy of the source rows with one value changed.
            corrected_hash, old_value, new_value, correction_report_date = append_corrected_source_version(
                con, source_file, file_hash, state, row_number
            )

        # Rebuild from the changed Bronze data using the project's real builders.
        run_builders(demo_db_path)

        with duckdb.connect(str(demo_db_path), read_only=True) as con:
            after = con.execute("""
                SELECT energy_met_mu, energy_required_mu, file_hash
                FROM gold.state_power_overview
                WHERE state=? AND delivery_date=?
            """, [state, delivery_date]).fetchone()
            counts = con.execute("""
                SELECT
                    (SELECT COUNT(*) FROM bronze.grid_india_consumption_raw
                     WHERE source_file=? AND file_hash IN (?, ?)) AS bronze_versions_rows,
                    (SELECT COUNT(*) FROM silver.daily_state_power_supply
                     WHERE state=? AND delivery_date=? AND file_hash IN (?, ?)) AS silver_versions,
                    (SELECT COUNT(*) FROM bronze.ingestion_log
                     WHERE source_name='GRID_INDIA' AND status='SKIPPED' AND file_hash=?) AS skipped_reruns,
                    (SELECT COUNT(*) FROM bronze.ingestion_log
                     WHERE source_name='GRID_INDIA' AND status='SUCCESS' AND file_hash=?) AS correction_successes
            """, [source_file, file_hash, corrected_hash, state, delivery_date,
                  file_hash, corrected_hash, file_hash, corrected_hash]).fetchone()
            checkpoint = con.execute("""
                SELECT last_successful_date
                FROM bronze.ingestion_checkpoint
                WHERE pipeline_name='GRID_INDIA_PSP'
            """).fetchone()[0]

        expected_required = round(float(before_required) + (new_value - old_value), 2)
        if abs(float(after[0]) - new_value) > 1e-8 or abs(float(after[1]) - expected_required) > 1e-8:
            raise AssertionError(
                f"Gold did not select corrected values: before={source_row}; after={after}"
            )
        if after[2] != corrected_hash or counts[2:] != (1, 1):
            raise AssertionError(
                f"Expected corrected hash plus one skip and one correction success; got {after}, {counts}"
            )
        if checkpoint != correction_report_date:
            raise AssertionError(
                f"Expected checkpoint {correction_report_date}, found {checkpoint}"
            )

        logger.info(
            "DEMO PASSED | delivery=%s | Bronze source rows across two versions=%s | "
            "Silver versions for %s=%s | unchanged rerun skipped=%s | correction success=%s",
            delivery_date, counts[0], state, counts[1], counts[2], counts[3],
        )
        logger.info(
            "Gold before: met=%.2f MU, required=%.2f MU | Gold after: met=%.2f MU, required=%.2f MU",
            old_value, before_required, after[0], after[1],
        )
        logger.info(
            "Checkpoint after correction=%s | the real Silver and Gold builders ran against a temporary DuckDB; "
            "the project database was read-only. Temporary DB removed at exit. Log=%s",
            checkpoint, LOG_PATH,
        )


if __name__ == "__main__":
    main()
