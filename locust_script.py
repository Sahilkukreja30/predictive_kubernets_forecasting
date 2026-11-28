import math
import os
import random
from locust import HttpUser, task, between, LoadTestShape


class WebsiteUser(HttpUser):
    host = os.getenv("LOCUST_TARGET_HOST", "http://localhost:8082")
    # Simulates active user traffic with 0.5 - 1.5s delay
    wait_time = between(0.5, 1.5)

    @task
    def load_home(self):
        self.client.get("/")


# Only register LoadTestShape when LOCUST_AUTO_SHAPE=1 is explicitly set.
# Keeping it unregistered by default allows interactive user scaling via
# Locust's Web UI (:8089) and the Predictive Autoscaler Dashboard (:8000).
if os.getenv("LOCUST_AUTO_SHAPE", "0") == "1":
    class RealisticDiurnalTraffic(LoadTestShape):
        # Compress a 24-hour cycle into 5 minutes (300 seconds).
        cycle_length = 300
        base_load = 20       # Minimum traffic at "night" (~20 req/s -> 1 pod)
        peak_amplitude = 100 # Maximum additional users at "midday" (~100 req/s -> 5-6 pods)

        def tick(self):
            run_time = self.get_run_time()

            cycle_position = (run_time % self.cycle_length) / self.cycle_length
            wave_multiplier = (math.sin(cycle_position * 2 * math.pi - (math.pi / 2)) + 1) / 2

            target_users = self.base_load + (self.peak_amplitude * wave_multiplier)
            jitter = random.uniform(-0.05, 0.05) * target_users

            final_users = int(target_users + jitter)
            spawn_rate = 10
            return (final_users, spawn_rate)
