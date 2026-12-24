"""Serve the local power intelligence dashboard from the Gold DuckDB tables."""

import argparse
import json
import logging
import webbrowser
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse

import duckdb


BASE_DIR = Path(__file__).resolve().parents[1]
DB_PATH = BASE_DIR / "data" / "power.duckdb"
HTML_PATH = BASE_DIR / "dashboard.html"
LOG_DIR = BASE_DIR / "runtime" / "logs"
LOG_DIR.mkdir(parents=True, exist_ok=True)
LOG_PATH = LOG_DIR / f"dashboard_{datetime.now():%Y%m%d_%H%M%S_%f}.log"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    handlers=[logging.FileHandler(LOG_PATH, encoding="utf-8"), logging.StreamHandler()],
)
logger = logging.getLogger(__name__)


def rows_as_dicts(cursor):
    columns = [column[0] for column in cursor.description]
    rows = []
    for values in cursor.fetchall():
        row = {}
        for key, value in zip(columns, values):
            if isinstance(value, (datetime,)):
                value = value.isoformat()
            elif hasattr(value, "isoformat"):
                value = value.isoformat()
            row[key] = value
        rows.append(row)
    return rows


def load_dashboard_data():
    """Read only curated tables. No user-provided SQL is accepted by this server."""
    with duckdb.connect(str(DB_PATH), read_only=True) as con:
        data = {
            "state_power": rows_as_dicts(con.execute("""
                SELECT delivery_date, report_date, state, energy_required_mu,
                       energy_met_mu, energy_shortage_mu, calculated_shortage_pct,
                       max_demand_met_mw, drawal_schedule_mu, od_ud_mu,
                       quality_status, source_file
                FROM gold.state_power_overview ORDER BY delivery_date, state
            """)),
            "mcp_history": rows_as_dicts(con.execute("""
                SELECT delivery_date, target_weighted_market_price_rs_mwh AS weighted_mcp_rs_mwh
                FROM gold.electricity_price_forecasting_data
                ORDER BY delivery_date
            """)),
            "forecast": rows_as_dicts(con.execute("SELECT * FROM gold.mcp_forecast_next_day")),
            "forecast_scores": rows_as_dicts(con.execute("""
                SELECT model_name, observations, evaluation_start, evaluation_end,
                       mae_rs_mwh, rmse_rs_mwh, mape_pct
                FROM gold.mcp_forecast_evaluation ORDER BY mae_rs_mwh
            """)),
            "generation": rows_as_dicts(con.execute("""
                SELECT * FROM gold.national_generation_mix ORDER BY report_date
            """)),
            "state_generation": rows_as_dicts(con.execute("""
                SELECT * FROM gold.state_generation_overview ORDER BY report_date, state
            """)),
            "generation_by_source": rows_as_dicts(con.execute("""
                SELECT * FROM gold.state_generation_by_source
                ORDER BY report_date, state, generation_source
            """)),
            "outages": rows_as_dicts(con.execute("""
                SELECT * FROM gold.generation_outage_overview ORDER BY report_date, state
            """)),
            "regional": rows_as_dicts(con.execute("""
                SELECT * FROM gold.regional_power_exchanges ORDER BY report_date, regional_pair
            """)),
            "international": rows_as_dicts(con.execute("""
                SELECT * FROM gold.international_power_exchanges
                ORDER BY report_date, schedule_direction, row_type, country_or_total
            """)),
            "interval_quality": rows_as_dicts(con.execute("""
                SELECT report_date, interval_count, quality_status
                FROM silver.daily_grid_generation_quality ORDER BY report_date
            """)),
        }
    data["served_at"] = datetime.now().isoformat(timespec="seconds")
    return data


class DashboardHandler(BaseHTTPRequestHandler):
    def send_json(self, status, body):
        payload = json.dumps(body, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def do_GET(self):
        path = urlparse(self.path).path
        if path == "/api/dashboard":
            try:
                payload = json.dumps(load_dashboard_data(), allow_nan=False).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
                logger.info("Served curated dashboard data (%s bytes)", len(payload))
            except Exception as exc:
                payload = json.dumps({"error": str(exc)}).encode("utf-8")
                self.send_response(500)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
                logger.exception("Dashboard data load failed")
            return
        if path in {"/", "/dashboard.html"}:
            page = HTML_PATH.read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(page)))
            self.end_headers()
            self.wfile.write(page)
            return
        self.send_error(404)

    def do_POST(self):
        path = urlparse(self.path).path
        if path != "/api/chat":
            self.send_error(404)
            return
        try:
            content_length = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            self.send_json(400, {"error": "Invalid request length."})
            return
        if content_length <= 0 or content_length > 5000:
            self.send_json(413, {"error": "Please send a shorter question."})
            return
        try:
            body = json.loads(self.rfile.read(content_length).decode("utf-8"))
            question = body.get("question", "") if isinstance(body, dict) else ""
            question = question.strip() if isinstance(question, str) else ""
            if not question:
                self.send_json(400, {"error": "Type a question first."})
                return
            if len(question) > 1000:
                self.send_json(413, {"error": "Questions are limited to 1,000 characters."})
                return
            # Import only after dashboard logging is configured; the QA module
            # has its own CLI logging setup at import time.
            import power_qa_agent

            response = power_qa_agent.answer_question(question)
            logger.info(
                "Chat answered intent=%s state=%s chars=%s",
                response["intent"], response["state"], len(question),
            )
            self.send_json(200, response)
        except Exception:
            logger.exception("Dashboard chat request failed")
            self.send_json(500, {
                "error": "I could not read the curated power data. Check the Gold tables and try again."
            })

    def log_message(self, format_string, *args):
        logger.info("HTTP " + format_string, *args)


def main():
    parser = argparse.ArgumentParser(description="Serve the local power intelligence dashboard")
    parser.add_argument("--host", default="127.0.0.1", help="Bind address (default: local machine only)")
    parser.add_argument("--port", type=int, default=8050)
    parser.add_argument("--open", action="store_true", help="Open the dashboard in the default browser")
    args = parser.parse_args()
    server = ThreadingHTTPServer((args.host, args.port), DashboardHandler)
    url = f"http://{args.host}:{args.port}"
    logger.info("Dashboard ready at %s; log=%s", url, LOG_PATH)
    if args.open:
        webbrowser.open(url)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        logger.info("Dashboard server stopped")
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
