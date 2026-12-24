"""Grounded question-answering over approved Gold data queries only.

An OpenAI model may classify the user's intent when OPENAI_API_KEY is set. The
model never writes SQL; every response is fetched through a fixed query template.
Without a key, a small local intent matcher keeps the agent usable offline.
"""

import argparse
import json
import logging
import os
from datetime import datetime
from pathlib import Path

import duckdb


BASE_DIR = Path(__file__).resolve().parents[1]
DB_PATH = BASE_DIR / "data" / "power.duckdb"
LOG_DIR = BASE_DIR / "runtime" / "logs"
LOG_DIR.mkdir(parents=True, exist_ok=True)
LOG_PATH = LOG_DIR / f"power_qa_{datetime.now():%Y%m%d_%H%M%S_%f}.log"
STATES = {"karnataka": "Karnataka", "maharashtra": "Maharashtra", "tamil nadu": "Tamil Nadu"}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    handlers=[logging.FileHandler(LOG_PATH, encoding="utf-8"), logging.StreamHandler()],
)
logger = logging.getLogger(__name__)


def local_intent(question):
    text = question.lower()
    state = next((value for key, value in STATES.items() if key in text), None)
    if any(word in text for word in ("forecast", "mcp", "market price", "weighted price")):
        intent = "mcp_forecast"
    elif any(word in text for word in ("outage", "offline", "capacity unavailable")):
        intent = "outage"
    elif any(word in text for word in ("cross-border", "cross border", "international trade", "country trade")):
        intent = "international_exchange"
    elif any(word in text for word in ("inter-regional", "regional exchange", "corridor")):
        intent = "regional_exchange"
    elif any(word in text for word in ("power position", "shortage", "energy met", "energy required", "demand")):
        intent = "state_power"
    else:
        intent = "unsupported"
    return {"intent": intent, "state": state}


def classify(question):
    if (
        os.getenv("POWER_QA_LOCAL_ONLY") == "1"
        or os.getenv("POWER_QA_USE_OPENAI") != "1"
        or not os.getenv("OPENAI_API_KEY")
    ):
        return local_intent(question)
    # The LLM classifies intent only. Query text and SQL always come from this file.
    from openai import OpenAI

    client = OpenAI()
    response = client.chat.completions.create(
        model=os.getenv("POWER_QA_MODEL", "gpt-4o-mini"),
        temperature=0,
        response_format={"type": "json_object"},
        messages=[
            {"role": "system", "content": (
                "Classify the question as one of state_power, outage, mcp_forecast, "
                "regional_exchange, international_exchange, unsupported. Return JSON "
                "with intent and state. State must be Karnataka, Maharashtra, Tamil Nadu, or null."
            )},
            {"role": "user", "content": question},
        ],
    )
    parsed = json.loads(response.choices[0].message.content)
    if parsed.get("intent") not in {
        "state_power", "outage", "mcp_forecast", "regional_exchange",
        "international_exchange", "unsupported",
    }:
        return {"intent": "unsupported", "state": None}
    if parsed.get("state") not in set(STATES.values()) | {None}:
        parsed["state"] = None
    return parsed


def query_gold(con, intent, state=None):
    if intent == "state_power":
        sql = """
            WITH latest AS (SELECT MAX(delivery_date) AS d FROM gold.state_power_overview)
            SELECT delivery_date, report_date, state, energy_required_mu, energy_met_mu,
                   energy_shortage_mu, calculated_shortage_pct, quality_status,
                   required_value_method, source_file, file_hash
            FROM gold.state_power_overview, latest
            WHERE delivery_date >= latest.d - INTERVAL 6 DAY
              AND (? IS NULL OR state = ?)
            ORDER BY delivery_date DESC, state
        """
        return con.execute(sql, [state, state]).fetchdf()
    if intent == "outage":
        sql = """
            WITH latest AS (SELECT MAX(report_date) AS d FROM gold.generation_outage_overview)
            SELECT report_date, state, monitored_capacity_mw, outage_capacity_mw,
                   outage_capacity_pct, quality_status, source_file, file_hash
            FROM gold.generation_outage_overview, latest
            WHERE report_date = latest.d AND (? IS NULL OR state = ?)
            ORDER BY state
        """
        return con.execute(sql, [state, state]).fetchdf()
    if intent == "mcp_forecast":
        return con.execute("""
            SELECT * FROM gold.mcp_forecast_next_day
        """).fetchdf(), con.execute("""
            SELECT model_name, evaluation_start, evaluation_end, observations,
                   mae_rs_mwh, rmse_rs_mwh, mape_pct
            FROM gold.mcp_forecast_evaluation ORDER BY mae_rs_mwh
        """).fetchdf()
    if intent == "regional_exchange":
        return con.execute("""
            WITH latest AS (SELECT MAX(report_date) AS d FROM gold.regional_power_exchanges)
            SELECT report_date, regional_pair, import_mu, export_mu, net_mu,
                   measure_note, source_file, file_hash
            FROM gold.regional_power_exchanges, latest
            WHERE report_date = latest.d ORDER BY regional_pair
        """).fetchdf()
    if intent == "international_exchange":
        return con.execute("""
            WITH latest AS (SELECT MAX(report_date) AS d FROM gold.international_power_exchanges)
            SELECT report_date, schedule_direction, row_type, country_or_total,
                   total_scheduled_mu, source_file, file_hash
            FROM gold.international_power_exchanges, latest
            WHERE report_date = latest.d ORDER BY schedule_direction, row_type, country_or_total
        """).fetchdf()
    return None


def explain(intent, result, state=None):
    if intent == "unsupported":
        return "I can answer questions about state power position, CEA outages, MCP forecasts, regional exchanges, and scheduled cross-border trade from the current Gold tables."
    if intent == "mcp_forecast":
        forecast, metrics = result
        if forecast.empty:
            return "No MCP forecast is available yet. Run scripts/forecast_mcp.py after building Gold."
        row = forecast.iloc[0]
        scores = "; ".join(
            f"{r.model_name}: MAE {r.mae_rs_mwh:.2f}, RMSE {r.rmse_rs_mwh:.2f}, MAPE {r.mape_pct:.2f}%"
            for r in metrics.itertuples()
        )
        return (
            f"Weighted MCP forecast for {row.forecast_date:%Y-%m-%d}: Rs {row.ridge_weighted_mcp_rs_mwh:.2f}/MWh "
            f"(as of {row.as_of_date:%Y-%m-%d}; status: {row.status}). Previous-day baseline: "
            f"Rs {row.previous_day_baseline_rs_mwh:.2f}/MWh; previous-week baseline: "
            f"Rs {row.seasonal_naive_7d_rs_mwh:.2f}/MWh. Walk-forward evaluation: {scores}. "
            "Source: gold.electricity_price_forecasting_data; these figures are forecasts/baselines, not observed prices."
        )
    if result.empty:
        return "The Gold tables contain no matching rows for that question."
    if intent == "state_power":
        frame = result
        start = frame["delivery_date"].min().strftime("%Y-%m-%d")
        end = frame["delivery_date"].max().strftime("%Y-%m-%d")
        details = []
        for state_name, group in frame.groupby("state", sort=True):
            required = float(group["energy_required_mu"].sum())
            met = float(group["energy_met_mu"].sum())
            shortage = float(group["energy_shortage_mu"].sum())
            pct = shortage / required * 100 if required else 0
            quality = ", ".join(sorted(set(group["quality_status"].dropna().astype(str))))
            details.append(
                f"{state_name}: required {required:.2f} MU, met {met:.2f} MU, "
                f"shortage {shortage:.2f} MU ({pct:.2f}%; quality {quality or 'not reported'})."
            )
        return (
            f"PSP state position for delivery dates {start} to {end}. "
            + " ".join(details)
            + " Required MU is calculated as reported energy met + reported shortage."
        )
    if intent == "outage":
        rows = []
        report_date = result.iloc[0]["report_date"]
        for r in result.itertuples():
            rows.append(
                f"{r.state}: {r.outage_capacity_mw:,.0f} MW out of "
                f"{r.monitored_capacity_mw:,.0f} MW monitored ({r.outage_capacity_pct:.1f}%)."
            )
        return (
            f"Latest CEA outage report is {report_date:%Y-%m-%d}. "
            + " ".join(rows)
            + " Outage MW is unavailable capacity, not energy shortage."
        )
    if intent == "regional_exchange":
        rows = [
            f"{r.regional_pair}: import {r.import_mu:.2f} MU, export {r.export_mu:.2f} MU, net {r.net_mu:.2f} MU."
            for r in result.itertuples()
        ]
        report_date = result.iloc[0]["report_date"]
        return (
            f"Regional exchange totals for report date {report_date:%Y-%m-%d}. "
            + " ".join(rows)
            + " Net follows the source report's sign convention; negative means the reported export is larger than import."
        )
    if intent == "international_exchange":
        rows = [
            f"{r.schedule_direction} {r.country_or_total}: {r.total_scheduled_mu:.2f} MU ({r.row_type})."
            for r in result.itertuples()
        ]
        return "Latest scheduled cross-border trade: " + " ".join(rows) + " These are schedules, not measured line flows."
    return "\n".join(result.to_string(index=False).splitlines())


def answer_question(question):
    """Return a grounded answer through the agent's approved query templates."""
    classification = classify(question)
    state = classification.get("state")
    intent = classification.get("intent", "unsupported")
    with duckdb.connect(str(DB_PATH), read_only=True) as con:
        result = query_gold(con, intent, state)
    return {
        "intent": intent,
        "state": state,
        "answer": explain(intent, result, state),
    }


def main():
    parser = argparse.ArgumentParser(description="Ask a grounded question about curated power data")
    parser.add_argument("question", nargs="+", help="Question about the available Gold data")
    args = parser.parse_args()
    question = " ".join(args.question)
    response = answer_question(question)
    print(response["answer"])
    logger.info(
        "intent=%s state=%s answer=%s",
        response["intent"], response["state"], response["answer"],
    )
    logger.info("QA run finished; log=%s", LOG_PATH)


if __name__ == "__main__":
    main()
