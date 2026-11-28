from collections import deque
from contextlib import asynccontextmanager
import math
import os
from pathlib import Path
import threading
import time
from typing import Literal, Optional

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from data_pipeline import FORECAST_HORIZON, get_dashboard_telemetry, train_and_forecast
from k8s_status import get_kubernetes_status
from locust_manager import LocustManager


BASE_DIR = Path(__file__).resolve().parent
STATIC_DIR = BASE_DIR / "static"
CAPACITY_PER_POD = float(os.getenv("CAPACITY_PER_POD", "20"))
DEFAULT_WORKLOAD = os.getenv("DEFAULT_WORKLOAD", "test-app")

locust_manager = LocustManager()

_timeline_lock = threading.Lock()
_timeline: deque[dict] = deque(maxlen=240)
_sampler_stop = threading.Event()


def _compute_replicas(demand_rps: float, min_replicas: int = 1, max_replicas: int = 10) -> tuple[int, int]:
    raw = max(1, math.ceil(max(0.0, demand_rps) / CAPACITY_PER_POD))
    clamped = max(min_replicas, min(raw, max_replicas))
    return raw, clamped


def _collect_state(workload_name: str) -> dict:
    telemetry = get_dashboard_telemetry()
    locust = locust_manager.get_status()
    k8s = get_kubernetes_status(workload_name=workload_name)

    autoscaler = k8s.get("autoscaler")
    min_rep = autoscaler["min_replicas"] if autoscaler else 1
    max_rep = autoscaler["max_replicas"] if autoscaler else 10

    current_rps = (
        telemetry["current_rps"]
        if telemetry["current_rps"] is not None
        else locust["total_rps"]
    )
    demand_source = "prometheus" if telemetry["prometheus_connected"] and telemetry["current_rps"] is not None else "locust"

    predicted_demand = (
        telemetry["predicted_demand"]
        if telemetry["predicted_demand"] is not None
        else float(current_rps or 0.0)
    )
    confidence_lower = (
        telemetry["confidence_lower"]
        if telemetry["confidence_lower"] is not None
        else predicted_demand
    )
    confidence_upper = (
        telemetry["confidence_upper"]
        if telemetry["confidence_upper"] is not None
        else predicted_demand
    )

    raw_rec, clamped_rec = _compute_replicas(predicted_demand, min_rep, max_rep)

    dep = k8s["deployment"]
    current_pods = (
        dep["ready_replicas"] or dep["current_replicas"] or dep["spec_replicas"]
        if k8s["connected"]
        else 0
    )
    demand_pods = (
        autoscaler["desired_replicas"]
        if autoscaler and autoscaler.get("desired_replicas")
        else clamped_rec
    )

    return {
        "timestamp": int(time.time() * 1000),
        "workload": workload_name,
        "capacity_per_pod": CAPACITY_PER_POD,
        "current_rps": round(float(current_rps or 0.0), 2),
        "demand_source": demand_source,
        "prometheus": telemetry,
        "forecast": {
            "horizon_seconds": FORECAST_HORIZON,
            "predicted_demand": round(float(predicted_demand), 2),
            "confidence_lower": round(float(confidence_lower), 2),
            "confidence_upper": round(float(confidence_upper), 2),
            "recommended_replicas": raw_rec,
            "clamped_replicas": clamped_rec,
            "demand_pods": demand_pods,
        },
        "kubernetes": {
            **k8s,
            "current_pods": current_pods,
        },
        "locust": locust,
        "pipeline": {
            "locust": "active" if locust["state"] in ("running", "spawning") else ("ready" if locust["reachable"] else "offline"),
            "prometheus": "active" if telemetry["prometheus_connected"] else "offline",
            "prophet": "active" if telemetry["model_ready"] else ("warming" if telemetry["prometheus_connected"] else "standby"),
            "operator": "active" if (autoscaler and "Healthy" in (autoscaler.get("message") or "")) else ("warning" if autoscaler else "offline"),
            "kubernetes": "active" if k8s["connected"] else "offline",
        },
    }


def _background_sampler() -> None:
    while not _sampler_stop.is_set():
        try:
            snap = _collect_state(DEFAULT_WORKLOAD)
            point = {
                "ts": snap["timestamp"],
                "actual_rps": snap["current_rps"],
                "predicted_demand": snap["forecast"]["predicted_demand"],
                "current_pods": snap["kubernetes"]["current_pods"],
                "demand_pods": snap["forecast"]["demand_pods"],
                "locust_users": snap["locust"]["user_count"],
                "locust_rps": snap["locust"]["total_rps"],
            }
            with _timeline_lock:
                _timeline.append(point)
        except Exception:
            pass
        _sampler_stop.wait(3.0)


@asynccontextmanager
async def lifespan(_: FastAPI):
    _sampler_stop.clear()
    thread = threading.Thread(target=_background_sampler, daemon=True)
    thread.start()
    try:
        yield
    finally:
        _sampler_stop.set()
        locust_manager.cleanup()


app = FastAPI(title="Predictive Autoscaling ML Service", lifespan=lifespan)

if STATIC_DIR.exists():
    app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


class ForecastResponse(BaseModel):
    target_workload: str
    forecast_horizon_seconds: int
    predicted_demand: float
    confidence_lower: float
    confidence_upper: float
    recommended_replicas: int


class LocustLaunchRequest(BaseModel):
    target_host: Optional[str] = None


class LocustScaleRequest(BaseModel):
    user_count: int = Field(..., ge=0, le=1000)
    spawn_rate: Optional[int] = Field(default=None, ge=1, le=200)
    target_host: Optional[str] = None


class LocustAdjustRequest(BaseModel):
    delta: int = Field(..., ge=-500, le=500)
    spawn_rate: Optional[int] = Field(default=None, ge=1, le=200)


class LocustModeRequest(BaseModel):
    mode: Literal["manual", "sine_wave"]
    base_load: int = Field(default=20, ge=1, le=500)
    peak_amplitude: int = Field(default=100, ge=0, le=500)
    cycle_length: int = Field(default=300, ge=30, le=3600)
    spawn_rate: int = Field(default=10, ge=1, le=200)
    target_host: Optional[str] = None


@app.get("/", include_in_schema=False)
def serve_dashboard():
    dashboard_file = STATIC_DIR / "dashboard.html"
    if not dashboard_file.exists():
        raise HTTPException(status_code=404, detail="Dashboard UI not found")
    return FileResponse(dashboard_file)


@app.get("/api/v1/forecast/{workload_name}", response_model=ForecastResponse)
def get_forecast(workload_name: str):
    forecast = train_and_forecast()

    predicted_demand = forecast["predicted_demand"]
    confidence_lower = forecast["confidence_lower"]
    confidence_upper = forecast["confidence_upper"]

    # Scaling policy: 1 replica per 20 requests/second
    recommended_replicas = max(1, math.ceil(predicted_demand / CAPACITY_PER_POD))

    return {
        "target_workload": workload_name,
        "forecast_horizon_seconds": FORECAST_HORIZON,
        "predicted_demand": round(predicted_demand, 2),
        "confidence_lower": round(confidence_lower, 2),
        "confidence_upper": round(confidence_upper, 2),
        "recommended_replicas": recommended_replicas,
    }


@app.get("/api/v1/dashboard/state")
def get_dashboard_state(workload: str = Query(default=DEFAULT_WORKLOAD)):
    state = _collect_state(workload)
    with _timeline_lock:
        timeline = list(_timeline)
    if not timeline:
        timeline = [
            {
                "ts": state["timestamp"],
                "actual_rps": state["current_rps"],
                "predicted_demand": state["forecast"]["predicted_demand"],
                "current_pods": state["kubernetes"]["current_pods"],
                "demand_pods": state["forecast"]["demand_pods"],
                "locust_users": state["locust"]["user_count"],
                "locust_rps": state["locust"]["total_rps"],
            }
        ]
    state["timeline"] = timeline
    return state


@app.get("/api/v1/locust/status")
def locust_status():
    return locust_manager.get_status()


@app.post("/api/v1/locust/launch")
def locust_launch(req: LocustLaunchRequest):
    try:
        return locust_manager.launch(target_host=req.target_host)
    except Exception as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc


@app.post("/api/v1/locust/scale")
def locust_scale(req: LocustScaleRequest):
    try:
        return locust_manager.set_users(
            user_count=req.user_count,
            spawn_rate=req.spawn_rate,
            target_host=req.target_host,
        )
    except Exception as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc


@app.post("/api/v1/locust/adjust")
def locust_adjust(req: LocustAdjustRequest):
    try:
        return locust_manager.adjust_users(delta=req.delta, spawn_rate=req.spawn_rate)
    except Exception as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc


@app.post("/api/v1/locust/stop")
def locust_stop():
    try:
        return locust_manager.stop_swarm()
    except Exception as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc


@app.post("/api/v1/locust/mode")
def locust_mode(req: LocustModeRequest):
    try:
        return locust_manager.set_sine_mode(
            enabled=(req.mode == "sine_wave"),
            base_load=req.base_load,
            peak_amplitude=req.peak_amplitude,
            cycle_length=req.cycle_length,
            spawn_rate=req.spawn_rate,
            target_host=req.target_host,
        )
    except Exception as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
