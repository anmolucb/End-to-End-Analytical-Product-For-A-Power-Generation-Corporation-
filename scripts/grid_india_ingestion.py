import hashlib
import json
import logging
import re
import uuid
from datetime import date, datetime
from io import BytesIO
from pathlib import Path
from urllib.parse import urljoin, urlparse

import duckdb
import pandas as pd
import requests
from bs4 import BeautifulSoup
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
REPORT_PAGE = "https://grid-india.in/en/reports/daily-psp-report"
WEB_API_BASE = "https://webapi.grid-india.in/api/v1"
WEB_CDN_BASE = "https://webcdn.grid-india.in/"
DB_PATH = BASE_DIR / "data" / "power.duckdb"
SOURCE_NAME = "GRID_INDIA"
CHECKPOINT_NAME = "GRID_INDIA_PSP"
LOG_DIR = BASE_DIR / "runtime" / "logs"

DB_PATH.parent.mkdir(parents=True, exist_ok=True)
LOG_DIR.mkdir(parents=True, exist_ok=True)

RUN_TIMESTAMP = datetime.now().strftime("%Y%m%d_%H%M%S_%f")
LOG_PATH = LOG_DIR / f"grid_india_ingestion_{RUN_TIMESTAMP}.log"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    handlers=[logging.FileHandler(LOG_PATH, encoding="utf-8"), logging.StreamHandler()],
)
logger = logging.getLogger(__name__)


# ============================================================
# HTTP SESSION AND REPORT DISCOVERY
# ============================================================

def create_session():
    session = requests.Session()
    session.headers.update({
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 Chrome/120 Safari/537.36"
        ),
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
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


def discover_reports(session):
    reports = []

    try:
        page_response = session.post(
            f"{WEB_API_BASE}/page",
            json={"_source": "GRDW", "_relPath": "/en/reports/daily-psp-report"},
            timeout=60,
        )
        page_response.raise_for_status()
        page_data = page_response.json()
        page_rows = page_data.get("retData") or []
        if page_data.get("flagType") != 0 or not page_rows:
            raise RuntimeError("Page metadata API returned no report metadata.")

        file_type = page_rows[0].get("FileType")
        if not file_type:
            raise RuntimeError("Page metadata has no report file type.")

        files_response = session.post(
            f"{WEB_API_BASE}/file",
            json={"_source": "GRDW", "_type": file_type},
            timeout=60,
        )
        files_response.raise_for_status()
        files_data = files_response.json()

        for item in files_data.get("retData") or []:
            relative_path = item.get("FilePath", "")
            if not relative_path.lower().endswith(".xls"):
                continue

            filename = Path(urlparse(relative_path).path).name
            match = re.fullmatch(
                r"(\d{2}\.\d{2}\.\d{2})_NLDC_PSP_\d+\.xls",
                filename,
                flags=re.IGNORECASE,
            )
            if match is None:
                continue

            reports.append({
                "report_date": datetime.strptime(match.group(1), "%d.%m.%y").date(),
                "filename": filename,
                "url": urljoin(WEB_CDN_BASE, relative_path.lstrip("/")),
            })
    except Exception as exc:
        logger.warning("GRID-INDIA file API lookup failed; trying HTML links: %s", exc)

    if not reports:
        logger.info("Checking report page HTML for direct Excel links")
        response = session.get(REPORT_PAGE, timeout=60)
        response.raise_for_status()
        soup = BeautifulSoup(response.text, "html.parser")

        for anchor in soup.find_all("a", href=True):
            file_url = urljoin(REPORT_PAGE, anchor["href"])
            filename = Path(urlparse(file_url).path).name
            match = re.fullmatch(
                r"(\d{2}\.\d{2}\.\d{2})_NLDC_PSP_\d+\.xls",
                filename,
                flags=re.IGNORECASE,
            )
            if match is None:
                continue

            reports.append({
                "report_date": datetime.strptime(match.group(1), "%d.%m.%y").date(),
                "filename": filename,
                "url": file_url,
            })

    if not reports:
        raise RuntimeError(
            "No PSP Excel links found on GRID-INDIA. The webpage structure may have changed."
        )

    reports.sort(key=lambda report: report["report_date"], reverse=True)
    logger.info("Found %s report links; latest is %s", len(reports), reports[0]["filename"])
    return reports


def download_report(session, report):
    logger.info("Downloading GRID-INDIA report %s", report["filename"])
    response = session.get(report["url"], timeout=120)
    response.raise_for_status()

    content = response.content
    if not content.startswith(b"\xD0\xCF\x11\xE0"):
        raise ValueError("Downloaded content is not a valid XLS file.")

    logger.info("Downloaded %s bytes for %s", len(content), report["filename"])
    return content


# ============================================================
# BRONZE DATABASE STORAGE (MATCHES backfill_consumption.py)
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


def initialize_bronze(con):
    con.execute("CREATE SCHEMA IF NOT EXISTS bronze")
    initialize_checkpoints(con)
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


def store_report(report, content):
    file_hash = hashlib.sha256(content).hexdigest()
    run_id = str(uuid.uuid4())
    ingested_at = datetime.now()
    records_read = 0
    records_inserted = 0

    con = duckdb.connect(str(DB_PATH))
    initialize_bronze(con)
    try:
        already_processed = con.execute("""
            SELECT COUNT(*)
            FROM bronze.ingestion_log
            WHERE source_name = 'GRID_INDIA'
              AND file_hash = ?
              AND status = 'SUCCESS'
        """, [file_hash]).fetchone()[0]

        if already_processed:
            update_checkpoint(
                con,
                CHECKPOINT_NAME,
                SOURCE_NAME,
                report["report_date"],
                report["filename"],
            )
            insert_ingestion_log(
                con, run_id, SOURCE_NAME, report["filename"], file_hash,
                report["report_date"], 0, 0, "SKIPPED", None, datetime.now(),
            )
            logger.info("SKIPPED: %s (identical content already ingested)", report["filename"])
            return

        sheets = pd.read_excel(BytesIO(content), sheet_name=None, dtype=object)
        rows = []
        for sheet_name, frame in sheets.items():
            frame = frame.dropna(how="all")
            records_read += len(frame)
            for row_number, row in enumerate(frame.to_dict(orient="records"), start=2):
                rows.append((
                    report["filename"],
                    file_hash,
                    sheet_name,
                    row_number,
                    ingested_at,
                    serialize_row(row),
                ))

        records_inserted = len(rows)
        con.execute("BEGIN TRANSACTION")
        if rows:
            con.executemany("""
                INSERT INTO bronze.grid_india_consumption_raw
                VALUES (?, ?, ?, ?, ?, ?)
            """, rows)

        insert_ingestion_log(
            con, run_id, SOURCE_NAME, report["filename"], file_hash,
            report["report_date"], records_read, records_inserted,
            "SUCCESS", None, ingested_at,
        )
        update_checkpoint(
            con,
            CHECKPOINT_NAME,
            SOURCE_NAME,
            report["report_date"],
            report["filename"],
            ingested_at,
        )
        con.execute("COMMIT")
        logger.info("SUCCESS: %s | Rows: %s", report["filename"], records_inserted)
    except Exception as exc:
        try:
            con.execute("ROLLBACK")
        except duckdb.TransactionException:
            pass
        insert_ingestion_log(
            con, run_id, SOURCE_NAME, report["filename"], file_hash,
            report["report_date"], records_read, 0, "FAILED", str(exc), datetime.now(),
        )
        logger.exception("FAILED: %s", report["filename"])
        raise
    finally:
        con.close()


# ============================================================
# MAIN PIPELINE
# ============================================================

def main():
    logger.info("Starting GRID-INDIA Daily PSP ingestion")
    try:
        with duckdb.connect(str(DB_PATH)) as con:
            checkpoint = get_checkpoint(con, CHECKPOINT_NAME)
        logger.info("GRID-INDIA PSP checkpoint: %s", checkpoint or "not set")
        session = create_session()
        reports = discover_reports(session)
        if checkpoint is None:
            selected_reports = [reports[0]]
        else:
            # Process reports newer than the shared PSP high-water mark in date order.
            selected_reports = sorted(
                (report for report in reports if report["report_date"] > checkpoint),
                key=lambda report: report["report_date"],
            )
            if not selected_reports:
                # Recheck the latest date so a corrected same-day file can be detected by hash.
                logger.info("No report newer than checkpoint; checking latest for a revision")
                selected_reports = [reports[0]]

        for report in selected_reports:
            content = download_report(session, report)
            store_report(report, content)
        logger.info("GRID-INDIA Daily PSP ingestion completed")
        print("\nGRID-INDIA Bronze ingestion completed.")
        print("Reports checked:", len(selected_reports))
        print("Latest report selected:", selected_reports[-1]["filename"])
        print("DuckDB table: bronze.grid_india_consumption_raw")
        print("Database:", DB_PATH)
        print("Run log:", LOG_PATH)
    except Exception:
        logger.exception("GRID-INDIA Daily PSP ingestion failed")
        raise


if __name__ == "__main__":
    main()
