import math
import os
import random
import shutil
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any, Optional

import requests


PROJECT_ROOT = Path(__file__).resolve().parent
DEFAULT_LOCUST_URL = os.getenv("LOCUST_URL", "http://127.0.0.1:8089").rstrip("/")
DEFAULT_TARGET_HOST = os.getenv("LOCUST_TARGET_HOST", "http://localhost:8082")


class LocustManager:
    """Controls and monitors a Locust instance (external or locally managed)."""

    def __init__(
        self,
        locust_url: str = DEFAULT_LOCUST_URL,
        default_host: str = DEFAULT_TARGET_HOST,
    ) -> None:
        self.locust_url = locust_url.rstrip("/")
        self.default_host = default_host
        self._lock = threading.Lock()
        self._proc: Optional[subprocess.Popen] = None
        self._target_users: int = 0
        self._last_swarm_at: float = 0.0
        self._spawn_rate: int = 10
        self._target_host: str = default_host
        self._mode: str = "manual"  # "manual" | "sine_wave"
        self._sine_stop = threading.Event()
        self._sine_thread: Optional[threading.Thread] = None
        self._sine_started_at: float = 0.0
        self._sine_config = {
            "base_load": 20,
            "peak_amplitude": 100,
            "cycle_length": 300,
            "spawn_rate": 10,
        }

    def _is_proc_alive(self) -> bool:
        return self._proc is not None and self._proc.poll() is None

    def _resolve_locust_cmd(self, target_host: str) -> list[str]:
        venv_locust = Path(sys.executable).with_name("locust")
        if venv_locust.exists():
            base = [str(venv_locust)]
        elif shutil.which("locust"):
            base = [shutil.which("locust")]  # type: ignore[list-item]
        else:
            base = [sys.executable, "-m", "locust"]

        return [
            *base,
            "-f",
            str(PROJECT_ROOT / "locust_script.py"),
            "--host",
            target_host,
            "--web-host",
            "127.0.0.1",
            "--web-port",
            "8089",
        ]

    def _fetch_stats(self, timeout: float = 1.5) -> Optional[dict[str, Any]]:
        try:
            resp = requests.get(f"{self.locust_url}/stats/requests", timeout=timeout)
            if resp.ok:
                return resp.json()
        except requests.RequestException:
            return None
        return None

    def get_status(self) -> dict[str, Any]:
        stats = self._fetch_stats()
        with self._lock:
            managed = self._is_proc_alive()
            target_users = self._target_users
            spawn_rate = self._spawn_rate
            target_host = self._target_host
            mode = self._mode
            sine_cfg = dict(self._sine_config)

        if stats is None:
            return {
                "reachable": False,
                "managed": managed,
                "locust_url": self.locust_url,
                "state": "offline",
                "user_count": 0,
                "target_users": target_users,
                "spawn_rate": spawn_rate,
                "target_host": target_host,
                "mode": mode,
                "sine_config": sine_cfg,
                "total_rps": 0.0,
                "fail_ratio": 0.0,
                "avg_response_time_ms": 0.0,
                "p95_response_time_ms": 0.0,
                "total_requests": 0,
                "total_failures": 0,
            }

        aggregated = next(
            (row for row in stats.get("stats", []) if row.get("name") == "Aggregated"),
            {},
        )
        state = str(stats.get("state", "ready"))
        user_count = int(stats.get("user_count") or 0)
        if state in ("ready", "stopped") and mode == "manual":
            target_users = user_count

        return {
            "reachable": True,
            "managed": managed,
            "locust_url": self.locust_url,
            "state": state,
            "user_count": user_count,
            "target_users": target_users if state in ("spawning", "running") else user_count,
            "spawn_rate": spawn_rate,
            "target_host": target_host,
            "mode": mode,
            "sine_config": sine_cfg,
            "total_rps": round(float(stats.get("total_rps") or 0.0), 2),
            "fail_ratio": round(float(stats.get("fail_ratio") or 0.0) * 100.0, 2),
            "avg_response_time_ms": round(float(aggregated.get("avg_response_time") or 0.0), 1),
            "p95_response_time_ms": round(
                float(stats.get("current_response_time_percentile_95") or 0.0), 1
            ),
            "total_requests": int(aggregated.get("num_requests") or 0),
            "total_failures": int(aggregated.get("num_failures") or 0),
        }

    def launch(self, target_host: Optional[str] = None) -> dict[str, Any]:
        host = (target_host or self._target_host or self.default_host).strip()
        if self._fetch_stats() is not None:
            with self._lock:
                self._target_host = host
            return self.get_status()

        with self._lock:
            self._target_host = host
            if not self._is_proc_alive():
                env = os.environ.copy()
                env["LOCUST_AUTO_SHAPE"] = "0"
                env["LOCUST_TARGET_HOST"] = host
                cmd = self._resolve_locust_cmd(host)
                self._proc = subprocess.Popen(
                    cmd,
                    cwd=str(PROJECT_ROOT),
                    env=env,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                )

        deadline = time.time() + 6.0
        while time.time() < deadline:
            if self._fetch_stats(timeout=0.8) is not None:
                return self.get_status()
            time.sleep(0.25)

        raise RuntimeError("Locust process started but web UI did not become ready on time.")

    def _stop_sine_loop(self) -> None:
        self._sine_stop.set()
        thread = self._sine_thread
        self._sine_thread = None
        if thread and thread.is_alive() and thread is not threading.current_thread():
            thread.join(timeout=1.0)
        self._mode = "manual"

    def _send_swarm(self, user_count: int, spawn_rate: int, target_host: str) -> None:
        payload = {
            "user_count": user_count,
            "spawn_rate": spawn_rate,
            "host": target_host,
        }
        resp = requests.post(f"{self.locust_url}/swarm", data=payload, timeout=3.0)
        resp.raise_for_status()
        body = resp.json()
        if isinstance(body, dict) and body.get("success") is False:
            raise RuntimeError(body.get("message", "Locust rejected swarm command"))

    def set_users(
        self,
        user_count: int,
        spawn_rate: Optional[int] = None,
        target_host: Optional[str] = None,
        from_auto: bool = False,
    ) -> dict[str, Any]:
        clamped_users = max(0, min(int(user_count), 1000))
        with self._lock:
            if not from_auto and self._mode == "sine_wave":
                self._stop_sine_loop()
            if spawn_rate is not None:
                self._spawn_rate = max(1, min(int(spawn_rate), 200))
            if target_host:
                self._target_host = target_host.strip()
            rate = self._spawn_rate
            host = self._target_host
            self._target_users = clamped_users
            self._last_swarm_at = time.time()

        if self._fetch_stats() is None:
            self.launch(host)

        if clamped_users == 0:
            resp = requests.get(f"{self.locust_url}/stop", timeout=3.0)
            resp.raise_for_status()
        else:
            self._send_swarm(clamped_users, rate, host)

        return self.get_status()

    def adjust_users(self, delta: int, spawn_rate: Optional[int] = None) -> dict[str, Any]:
        status = self.get_status()
        with self._lock:
            recently_swarmed = (time.time() - self._last_swarm_at) < 4.0
            tracked = self._target_users
        if not status["reachable"] or status["state"] == "spawning" or recently_swarmed:
            base_users = tracked
        else:
            base_users = status["user_count"]
        return self.set_users(base_users + int(delta), spawn_rate=spawn_rate)

    def stop_swarm(self) -> dict[str, Any]:
        with self._lock:
            self._stop_sine_loop()
            self._target_users = 0

        if self._fetch_stats() is not None:
            resp = requests.get(f"{self.locust_url}/stop", timeout=3.0)
            resp.raise_for_status()
        return self.get_status()

    def set_sine_mode(
        self,
        enabled: bool,
        base_load: int = 20,
        peak_amplitude: int = 100,
        cycle_length: int = 300,
        spawn_rate: int = 10,
        target_host: Optional[str] = None,
    ) -> dict[str, Any]:
        if not enabled:
            with self._lock:
                self._stop_sine_loop()
            return self.get_status()

        host = (target_host or self._target_host or self.default_host).strip()
        if self._fetch_stats() is None:
            self.launch(host)

        with self._lock:
            self._stop_sine_loop()
            self._sine_stop.clear()
            self._mode = "sine_wave"
            self._target_host = host
            self._spawn_rate = max(1, min(int(spawn_rate), 200))
            self._sine_config = {
                "base_load": max(1, int(base_load)),
                "peak_amplitude": max(0, int(peak_amplitude)),
                "cycle_length": max(30, int(cycle_length)),
                "spawn_rate": self._spawn_rate,
            }
            self._sine_started_at = time.time()
            thread = threading.Thread(target=self._run_sine_loop, daemon=True)
            self._sine_thread = thread
            thread.start()

        return self.get_status()

    def _run_sine_loop(self) -> None:
        while not self._sine_stop.is_set():
            with self._lock:
                cfg = dict(self._sine_config)
                elapsed = time.time() - self._sine_started_at

            cycle_pos = (elapsed % cfg["cycle_length"]) / cfg["cycle_length"]
            wave = (math.sin(cycle_pos * 2 * math.pi - (math.pi / 2)) + 1) / 2
            target = cfg["base_load"] + (cfg["peak_amplitude"] * wave)
            jitter = random.uniform(-0.04, 0.04) * target
            users = max(1, int(round(target + jitter)))

            try:
                self.set_users(users, spawn_rate=cfg["spawn_rate"], from_auto=True)
            except Exception:
                pass

            self._sine_stop.wait(3.0)

    def cleanup(self) -> None:
        with self._lock:
            self._stop_sine_loop()
            if self._is_proc_alive() and self._proc is not None:
                self._proc.terminate()
                try:
                    self._proc.wait(timeout=3.0)
                except subprocess.TimeoutExpired:
                    self._proc.kill()
                self._proc = None
