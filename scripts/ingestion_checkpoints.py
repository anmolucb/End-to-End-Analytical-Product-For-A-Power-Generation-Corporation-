from datetime import date, datetime


def initialize_ingestion_log(con):
    """Create the shared run ledger and add report_date to older databases."""
    con.execute("CREATE SCHEMA IF NOT EXISTS bronze")
    con.execute("""
        CREATE TABLE IF NOT EXISTS bronze.ingestion_log (
            run_id VARCHAR,
            source_name VARCHAR,
            source_file VARCHAR,
            file_hash VARCHAR,
            report_date DATE,
            records_read INTEGER,
            records_inserted INTEGER,
            status VARCHAR,
            error_message VARCHAR,
            ingested_at TIMESTAMP
        )
    """)
    # Existing databases already have the original nine columns. Add this in place
    # so the established database file and ingestion history remain intact.
    con.execute("ALTER TABLE bronze.ingestion_log ADD COLUMN IF NOT EXISTS report_date DATE")


def insert_ingestion_log(
    con,
    run_id,
    source_name,
    source_file,
    file_hash,
    report_date,
    records_read,
    records_inserted,
    status,
    error_message,
    ingested_at,
):
    """Write a SUCCESS, FAILED, or SKIPPED file-level ingestion event."""
    con.execute("""
        INSERT INTO bronze.ingestion_log (
            run_id, source_name, source_file, file_hash, report_date,
            records_read, records_inserted, status, error_message, ingested_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    """, [
        run_id,
        source_name,
        source_file,
        file_hash,
        report_date,
        records_read,
        records_inserted,
        status,
        error_message,
        ingested_at,
    ])


def initialize_checkpoints(con):
    """Create a monotonic high-water mark for each logical data pipeline."""
    con.execute("CREATE SCHEMA IF NOT EXISTS bronze")
    con.execute("""
        CREATE TABLE IF NOT EXISTS bronze.ingestion_checkpoint (
            pipeline_name VARCHAR PRIMARY KEY,
            source_name VARCHAR NOT NULL,
            last_successful_date DATE,
            last_source_file VARCHAR,
            updated_at TIMESTAMP NOT NULL
        )
    """)


def get_checkpoint(con, pipeline_name):
    initialize_checkpoints(con)
    row = con.execute("""
        SELECT last_successful_date
        FROM bronze.ingestion_checkpoint
        WHERE pipeline_name = ?
    """, [pipeline_name]).fetchone()
    return row[0] if row else None


def update_checkpoint(
    con,
    pipeline_name,
    source_name,
    successful_date,
    source_file,
    updated_at=None,
):
    if successful_date is None:
        return
    if isinstance(successful_date, datetime):
        successful_date = successful_date.date()
    if not isinstance(successful_date, date):
        raise TypeError("successful_date must be a datetime.date value")
    if updated_at is None:
        updated_at = datetime.now()

    initialize_checkpoints(con)
    # A late older file is still ingested, but cannot move the high-water mark back.
    con.execute("""
        INSERT INTO bronze.ingestion_checkpoint (
            pipeline_name, source_name, last_successful_date,
            last_source_file, updated_at
        )
        VALUES (?, ?, ?, ?, ?)
        ON CONFLICT (pipeline_name) DO UPDATE SET
            source_name = excluded.source_name,
            last_successful_date = GREATEST(
                bronze.ingestion_checkpoint.last_successful_date,
                excluded.last_successful_date
            ),
            last_source_file = CASE
                WHEN excluded.last_successful_date >=
                     bronze.ingestion_checkpoint.last_successful_date
                THEN excluded.last_source_file
                ELSE bronze.ingestion_checkpoint.last_source_file
            END,
            updated_at = excluded.updated_at
    """, [pipeline_name, source_name, successful_date, source_file, updated_at])
