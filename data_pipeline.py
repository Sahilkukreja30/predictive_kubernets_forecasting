import os
import threading
import time
from typing import Any

import pandas as pd
import requests
from prophet import Prophet

PROMETHEUS_URL = os.getenv("PROMETHEUS_URL", "http://localhost:9090").rstrip("/")
QUERY = "rate(nginx_http_requests_total[1m])"
FORECAST_HORIZON = 120  # 2 minutes ahead (120 seconds)
MIN_OBSERVATIONS = 60
FORECAST_CACHE_TTL = 10.0

_forecast_lock = threading.Lock()
_forecast_cache: dict[str, Any] = {"timestamp": 0.0, "payload": None}


def _query_prometheus_range(
    window_seconds: int = 600,
    step: str = "5s",
    timeout: float = 30.0,
) -> pd.DataFrame:
    end_time = time.time()
    start_time = end_time - window_seconds

    response = requests.get(
        f"{PROMETHEUS_URL}/api/v1/query_range",
        params={
            "query": QUERY,
            "start": start_time,
            "end": end_time,
            "step": step,
        },
        timeout=timeout,
    )
    response.raise_for_status()

    result = response.json()
    if result.get("status") != "success":
        raise RuntimeError("Prometheus query failed")

    series = result.get("data", {}).get("result", [])
    if not series:
        return pd.DataFrame(columns=["ds", "y"])

    values = series[0]["values"]
    df = pd.DataFrame(values, columns=["Timestamp", "Requests/s"])
    df["ds"] = pd.to_datetime(df["Timestamp"].astype(float), unit="s")
    df["y"] = pd.to_numeric(df["Requests/s"], errors="coerce")
    df = df[["ds", "y"]].dropna().sort_values("ds").reset_index(drop=True)
    return df


def fetch_prometheus_metrics() -> pd.DataFrame:
    """Fetch historical RPS measurements directly from Prometheus."""
    df = _query_prometheus_range(window_seconds=600, step="5s", timeout=30.0)
    if df.empty:
        raise ValueError("No RPS data returned by Prometheus")
    print(f"Fetched {len(df)} observations from Prometheus")

    if len(df) < MIN_OBSERVATIONS:
        raise ValueError(f"Insufficient historical observations: {len(df)}")

    return df


def _fit_and_predict(df_prophet: pd.DataFrame, horizon_seconds: int = FORECAST_HORIZON) -> pd.DataFrame:
    """Train Prophet with 5-minute seasonality and return future forecast rows."""
    model = Prophet(
        daily_seasonality=False,
        weekly_seasonality=False,
        yearly_seasonality=False,
        seasonality_mode="additive",
    )
    model.add_seasonality(
        name="simulated_diurnal",
        period=5 / 1440,
        fourier_order=5,
    )
    model.fit(df_prophet)

    future = model.make_future_dataframe(periods=horizon_seconds, freq="s")
    forecast = model.predict(future)
    return forecast.tail(horizon_seconds).reset_index(drop=True)


def train_and_forecast() -> dict[str, float]:
    """Fetch Prometheus metrics, train Prophet, and forecast the next two minutes."""
    df_prophet = fetch_prometheus_metrics()
    future_forecast = _fit_and_predict(df_prophet, FORECAST_HORIZON)

    print("\n--- Forecast at different time horizons ---")
    for seconds in [30, 60, 120]:
        if seconds <= len(future_forecast):
            row = future_forecast.iloc[seconds - 1]
            print(f"{seconds}s ahead: {row['yhat']:.2f} RPS")

    peak_row = future_forecast.loc[future_forecast["yhat"].idxmax()]
    return {
        "predicted_demand": max(0.0, float(peak_row["yhat"])),
        "confidence_lower": max(0.0, float(peak_row["yhat_lower"])),
        "confidence_upper": max(0.0, float(peak_row["yhat_upper"])),
    }


def get_dashboard_telemetry() -> dict[str, Any]:
    """
    Non-raising telemetry helper for the live dashboard.
    Returns Prometheus history + cached Prophet forecast curve when ready.
    """
    now = time.time()
    with _forecast_lock:
        cached = _forecast_cache.get("payload")
        if cached is not None and (now - _forecast_cache["timestamp"]) < FORECAST_CACHE_TTL:
            return cached

    try:
        df = _query_prometheus_range(window_seconds=600, step="5s", timeout=2.5)
    except Exception as exc:
        payload = {
            "prometheus_connected": False,
            "prometheus_error": str(exc),
            "current_rps": None,
            "observation_count": 0,
            "model_ready": False,
            "model_status": "Waiting for Prometheus connection",
            "predicted_demand": None,
            "confidence_lower": None,
            "confidence_upper": None,
            "history": [],
            "forecast": [],
        }
        return payload

    history = [
        {
            "ts": int(row["ds"].timestamp() * 1000),
            "rps": round(max(0.0, float(row["y"])), 3),
        }
        for _, row in df.tail(120).iterrows()
    ]
    current_rps = round(max(0.0, float(df["y"].iloc[-1])), 2) if not df.empty else 0.0
    obs_count = len(df)

    if obs_count == 0:
        payload = {
            "prometheus_connected": True,
            "prometheus_error": None,
            "current_rps": 0.0,
            "observation_count": 0,
            "model_ready": False,
            "model_status": "Prometheus connected — waiting for RPS samples",
            "predicted_demand": None,
            "confidence_lower": None,
            "confidence_upper": None,
            "history": [],
            "forecast": [],
        }
    elif obs_count < MIN_OBSERVATIONS:
        payload = {
            "prometheus_connected": True,
            "prometheus_error": None,
            "current_rps": current_rps,
            "observation_count": obs_count,
            "model_ready": False,
            "model_status": f"Warming up Prophet ({obs_count}/{MIN_OBSERVATIONS} samples)",
            "predicted_demand": current_rps,
            "confidence_lower": current_rps,
            "confidence_upper": current_rps,
            "history": history,
            "forecast": [],
        }
    else:
        future_forecast = _fit_and_predict(df, FORECAST_HORIZON)
        peak_row = future_forecast.loc[future_forecast["yhat"].idxmax()]
        sampled = future_forecast.iloc[4::5]
        forecast_points = [
            {
                "ts": int(row["ds"].timestamp() * 1000),
                "yhat": round(max(0.0, float(row["yhat"])), 3),
                "lower": round(max(0.0, float(row["yhat_lower"])), 3),
                "upper": round(max(0.0, float(row["yhat_upper"])), 3),
            }
            for _, row in sampled.iterrows()
        ]
        payload = {
            "prometheus_connected": True,
            "prometheus_error": None,
            "current_rps": current_rps,
            "observation_count": obs_count,
            "model_ready": True,
            "model_status": f"Prophet active ({obs_count} samples)",
            "predicted_demand": round(max(0.0, float(peak_row["yhat"])), 2),
            "confidence_lower": round(max(0.0, float(peak_row["yhat_lower"])), 2),
            "confidence_upper": round(max(0.0, float(peak_row["yhat_upper"])), 2),
            "history": history,
            "forecast": forecast_points,
        }

    with _forecast_lock:
        _forecast_cache["timestamp"] = time.time()
        _forecast_cache["payload"] = payload

    return payload
