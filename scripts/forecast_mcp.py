"""Evaluate daily weighted MCP models and write a next-day forecast to DuckDB."""

import logging
from datetime import datetime, timedelta
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd
from sklearn.linear_model import Ridge
from sklearn.model_selection import TimeSeriesSplit
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler


BASE_DIR = Path(__file__).resolve().parents[1]
DB_PATH = BASE_DIR / "data" / "power.duckdb"
LOG_DIR = BASE_DIR / "runtime" / "logs"
LOG_DIR.mkdir(parents=True, exist_ok=True)
LOG_PATH = LOG_DIR / f"mcp_forecast_{datetime.now():%Y%m%d_%H%M%S_%f}.log"
TEST_FRACTION = 0.30
RIDGE_ALPHAS = (0.01, 0.1, 1.0, 3.0, 10.0, 30.0, 100.0, 300.0, 1000.0)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    handlers=[logging.FileHandler(LOG_PATH, encoding="utf-8"), logging.StreamHandler()],
)
logger = logging.getLogger(__name__)


def make_features(observations):
    """Build causal lag/calendar features; every price feature uses prior days."""
    frame = observations.copy().sort_index()
    frame["lag_1"] = frame["target"].shift(1)
    frame["lag_7"] = frame["target"].shift(7)
    # Shift before rolling so today's target never enters today's predictors.
    frame["rolling_mean_7"] = frame["target"].shift(1).rolling(7).mean()
    dow = frame.index.day_of_week
    month = frame.index.month
    frame["dow_sin"] = np.sin(2 * np.pi * dow / 7)
    frame["dow_cos"] = np.cos(2 * np.pi * dow / 7)
    frame["month_sin"] = np.sin(2 * np.pi * (month - 1) / 12)
    frame["month_cos"] = np.cos(2 * np.pi * (month - 1) / 12)
    return frame.dropna()


def score(actual, predicted):
    errors = np.asarray(actual) - np.asarray(predicted)
    nonzero = np.asarray(actual) != 0
    mape = float(np.mean(np.abs(errors[nonzero] / np.asarray(actual)[nonzero])) * 100) if nonzero.any() else None
    return float(np.mean(np.abs(errors))), float(np.sqrt(np.mean(errors ** 2))), mape


def save_frame(con, table_name, frame):
    temp_name = "_forecast_output_frame"
    con.register(temp_name, frame)
    con.execute(f"CREATE OR REPLACE TABLE {table_name} AS SELECT * FROM {temp_name}")
    con.unregister(temp_name)


def select_ridge_alpha(training_features, feature_cols):
    """Select alpha using expanding, chronological folds on training history only.

    Each validation row uses lag features that were available at that date. The
    final 30% holdout is deliberately kept outside this selection step.
    """
    n_splits = 5
    test_size = min(28, max(14, len(training_features) // (n_splits + 2)))
    while n_splits > 2 and len(training_features) - n_splits * test_size < 60:
        n_splits -= 1
    if len(training_features) - n_splits * test_size < 60:
        raise RuntimeError("Not enough training history for time-series alpha cross-validation")

    splitter = TimeSeriesSplit(n_splits=n_splits, test_size=test_size)
    rows = []
    for alpha in RIDGE_ALPHAS:
        fold_mae, fold_rmse, fold_mape = [], [], []
        for train_idx, valid_idx in splitter.split(training_features):
            train = training_features.iloc[train_idx]
            valid = training_features.iloc[valid_idx]
            model = make_pipeline(StandardScaler(), Ridge(alpha=alpha))
            model.fit(train[feature_cols], train["target"])
            predictions = model.predict(valid[feature_cols])
            mae, rmse, mape = score(valid["target"].to_numpy(), predictions)
            fold_mae.append(mae)
            fold_rmse.append(rmse)
            if mape is not None:
                fold_mape.append(mape)
        rows.append({
            "alpha": alpha,
            "folds": n_splits,
            "validation_observations": n_splits * test_size,
            "mean_mae_rs_mwh": float(np.mean(fold_mae)),
            "mean_rmse_rs_mwh": float(np.mean(fold_rmse)),
            "mean_mape_pct": float(np.mean(fold_mape)) if fold_mape else None,
        })
    results = pd.DataFrame(rows).sort_values(
        ["mean_mae_rs_mwh", "mean_rmse_rs_mwh", "alpha"], kind="stable"
    ).reset_index(drop=True)
    results.insert(0, "selection_rank", np.arange(1, len(results) + 1))
    return float(results.iloc[0]["alpha"]), results


def main():
    logger.info("Loading curated weighted MCP history")
    with duckdb.connect(str(DB_PATH)) as con:
        data = con.execute("""
            SELECT delivery_date, target_weighted_market_price_rs_mwh
            FROM gold.electricity_price_forecasting_data
            WHERE target_weighted_market_price_rs_mwh IS NOT NULL
            ORDER BY delivery_date
        """).fetchdf()
        if data.empty:
            raise RuntimeError("No weighted MCP history is available in Gold")

        data["delivery_date"] = pd.to_datetime(data["delivery_date"])
        series = data.set_index("delivery_date")["target_weighted_market_price_rs_mwh"].astype(float)
        calendar = pd.date_range(series.index.min(), series.index.max(), freq="D")
        series = series.reindex(calendar)
        if series.isna().any():
            missing = series[series.isna()].index.strftime("%Y-%m-%d").tolist()
            raise RuntimeError(f"MCP history has missing delivery dates; refusing to train: {missing[:10]}")
        observations = pd.DataFrame({"target": series})
        features = make_features(observations)
        feature_cols = ["lag_1", "lag_7", "rolling_mean_7", "dow_sin", "dow_cos", "month_sin", "month_cos"]

        split_at = int(len(features) * (1 - TEST_FRACTION))
        if split_at < 60 or len(features) - split_at < 14:
            raise RuntimeError("Not enough history for chronological evaluation")

        selected_alpha, alpha_cv = select_ridge_alpha(features.iloc[:split_at], feature_cols)
        logger.info(
            "Time-series alpha CV (training history only; select by mean fold MAE):\n%s",
            alpha_cv.to_string(index=False),
        )
        logger.info("Selected Ridge alpha=%s", selected_alpha)

        # Expanding one-step walk-forward: each day uses only data known before
        # that day, and the previous test day's actual is available for the next.
        prediction_rows = []
        for position in range(split_at, len(features)):
            train = features.iloc[:position]
            test = features.iloc[[position]]
            model = make_pipeline(StandardScaler(), Ridge(alpha=selected_alpha))
            model.fit(train[feature_cols], train["target"])
            prediction_rows.append({
                "delivery_date": test.index[0].date(),
                "actual_weighted_mcp_rs_mwh": float(test["target"].iloc[0]),
                "previous_day_rs_mwh": float(test["lag_1"].iloc[0]),
                "seasonal_naive_7d_rs_mwh": float(test["lag_7"].iloc[0]),
                "ridge_rs_mwh": float(model.predict(test[feature_cols])[0]),
            })
        predictions = pd.DataFrame(prediction_rows)

        eval_rows = []
        actual = predictions["actual_weighted_mcp_rs_mwh"].to_numpy()
        for name, column in [
            ("previous_day", "previous_day_rs_mwh"),
            ("seasonal_naive_7d", "seasonal_naive_7d_rs_mwh"),
            ("ridge", "ridge_rs_mwh"),
        ]:
            mae, rmse, mape = score(actual, predictions[column].to_numpy())
            eval_rows.append({
                "model_name": name,
                "evaluation_start": predictions["delivery_date"].min(),
                "evaluation_end": predictions["delivery_date"].max(),
                "observations": len(predictions),
                "mae_rs_mwh": mae,
                "rmse_rs_mwh": rmse,
                "mape_pct": mape,
                "evaluation_method": "expanding_one_step_walk_forward",
                "ridge_alpha": selected_alpha if name == "ridge" else None,
            })
        evaluation = pd.DataFrame(eval_rows)

        # Fit through the latest observed date to forecast the following day.
        final_model = make_pipeline(StandardScaler(), Ridge(alpha=selected_alpha))
        final_model.fit(features[feature_cols], features["target"])
        latest_date = series.index[-1]
        next_date = latest_date + timedelta(days=1)
        next_row = pd.DataFrame(index=[next_date])
        next_row["lag_1"] = series.iloc[-1]
        next_row["lag_7"] = series.iloc[-7]
        next_row["rolling_mean_7"] = series.iloc[-7:].mean()
        next_row["dow_sin"] = np.sin(2 * np.pi * next_date.day_of_week / 7)
        next_row["dow_cos"] = np.cos(2 * np.pi * next_date.day_of_week / 7)
        next_row["month_sin"] = np.sin(2 * np.pi * (next_date.month - 1) / 12)
        next_row["month_cos"] = np.cos(2 * np.pi * (next_date.month - 1) / 12)
        next_forecast = pd.DataFrame([{
            "forecast_date": next_date.date(),
            "as_of_date": latest_date.date(),
            "ridge_weighted_mcp_rs_mwh": float(final_model.predict(next_row[feature_cols])[0]),
            "previous_day_baseline_rs_mwh": float(series.iloc[-1]),
            "seasonal_naive_7d_rs_mwh": float(series.iloc[-7]),
            "model_name": f"Ridge(alpha={selected_alpha:g}), standardized lag and calendar features",
            "status": "FORECAST",
        }])

        save_frame(con, "gold.mcp_forecast_predictions", predictions)
        save_frame(con, "gold.mcp_forecast_evaluation", evaluation)
        save_frame(con, "gold.mcp_forecast_next_day", next_forecast)
        save_frame(con, "gold.mcp_ridge_alpha_cv", alpha_cv)
    logger.info("Selected Ridge alpha: %s", selected_alpha)
    logger.info("Alpha cross-validation results:\n%s", alpha_cv.to_string(index=False))
    logger.info("Walk-forward results:\n%s", evaluation.to_string(index=False))
    logger.info("Next-day forecast:\n%s", next_forecast.to_string(index=False))
    logger.info("Forecast run finished; log=%s", LOG_PATH)


if __name__ == "__main__":
    main()
