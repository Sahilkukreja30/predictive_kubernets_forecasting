import json
import os
import shutil
import subprocess
from typing import Any, Optional


def _run_kubectl(args: list[str], timeout: float = 2.5) -> tuple[bool, str, str]:
    kubectl = shutil.which("kubectl")
    if not kubectl:
        return False, "", "kubectl binary not found in PATH"

    env = os.environ.copy()
    if not env.get("KUBECONFIG"):
        default_cfg = os.path.expanduser("~/.kube/config")
        kind_cfg = os.path.expanduser("~/.kube/kind-config.yaml")
        if os.path.exists(default_cfg) and os.path.getsize(default_cfg) > 50:
            pass
        elif os.path.exists(kind_cfg):
            env["KUBECONFIG"] = kind_cfg

    try:
        proc = subprocess.run(
            [kubectl, *args],
            env=env,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
        return proc.returncode == 0, proc.stdout.strip(), proc.stderr.strip()
    except subprocess.TimeoutExpired:
        return False, "", "kubectl timed out"
    except Exception as exc:
        return False, "", str(exc)


def _clean_kubectl_error(err: str) -> str:
    lines = [ln.strip() for ln in err.splitlines() if ln.strip()]
    for ln in reversed(lines):
        if not ln.startswith(("E", "W", "I")) or "memcache.go" not in ln:
            return ln
    return lines[-1] if lines else "Kubernetes cluster unreachable"


def get_kubernetes_status(
    workload_name: str = "test-app",
    namespace: str = "default",
) -> dict[str, Any]:
    """Fetch live Deployment, Pod, and PredictiveAutoscaler CR status via kubectl."""
    ok_ctx, ctx_out, ctx_err = _run_kubectl(["config", "current-context"], timeout=1.5)
    context = ctx_out if ok_ctx and ctx_out else "none"

    ok_dep, dep_out, dep_err = _run_kubectl(
        ["get", "deployment", workload_name, "-n", namespace, "-o", "json"]
    )
    if not ok_dep:
        return {
            "connected": False,
            "context": context,
            "error": _clean_kubectl_error(dep_err or ctx_err),
            "deployment": {
                "name": workload_name,
                "spec_replicas": 0,
                "current_replicas": 0,
                "ready_replicas": 0,
                "available_replicas": 0,
                "updated_replicas": 0,
            },
            "pods": [],
            "autoscaler": None,
        }

    dep_json = json.loads(dep_out)
    dep_spec = dep_json.get("spec", {})
    dep_status = dep_json.get("status", {})

    deployment = {
        "name": workload_name,
        "spec_replicas": int(dep_spec.get("replicas") or 0),
        "current_replicas": int(dep_status.get("replicas") or 0),
        "ready_replicas": int(dep_status.get("readyReplicas") or 0),
        "available_replicas": int(dep_status.get("availableReplicas") or 0),
        "updated_replicas": int(dep_status.get("updatedReplicas") or 0),
    }

    pods: list[dict[str, Any]] = []
    ok_pods, pods_out, _ = _run_kubectl(
        ["get", "pods", "-l", f"app={workload_name}", "-n", namespace, "-o", "json"]
    )
    if ok_pods and pods_out:
        pod_list = json.loads(pods_out).get("items", [])
        for pod in pod_list:
            meta = pod.get("metadata", {})
            status = pod.get("status", {})
            spec = pod.get("spec", {})
            container_statuses = status.get("containerStatuses", [])
            ready = bool(container_statuses) and all(cs.get("ready") for cs in container_statuses)
            restarts = sum(int(cs.get("restartCount") or 0) for cs in container_statuses)
            terminating = bool(meta.get("deletionTimestamp"))
            phase = "Terminating" if terminating else status.get("phase", "Unknown")
            pods.append(
                {
                    "name": meta.get("name", "unknown"),
                    "phase": phase,
                    "ready": ready,
                    "restarts": restarts,
                    "ip": status.get("podIP") or "—",
                    "node": spec.get("nodeName") or "—",
                    "created_at": meta.get("creationTimestamp"),
                }
            )

    autoscaler: Optional[dict[str, Any]] = None
    ok_pa, pa_out, _ = _run_kubectl(
        ["get", "predictiveautoscalers.autoscaling.minorproject.io", "-n", namespace, "-o", "json"]
    )
    if ok_pa and pa_out:
        items = json.loads(pa_out).get("items", [])
        match = next(
            (
                item
                for item in items
                if item.get("spec", {}).get("targetDeployment") == workload_name
            ),
            items[0] if items else None,
        )
        if match:
            pa_meta = match.get("metadata", {})
            pa_spec = match.get("spec", {})
            pa_status = match.get("status", {})
            autoscaler = {
                "name": pa_meta.get("name"),
                "target_deployment": pa_spec.get("targetDeployment"),
                "min_replicas": int(pa_spec.get("minReplicas") or 1),
                "max_replicas": int(pa_spec.get("maxReplicas") or 10),
                "poll_interval_seconds": int(pa_spec.get("pollIntervalSeconds") or 30),
                "current_replicas": int(pa_status.get("currentReplicas") or 0),
                "desired_replicas": int(pa_status.get("desiredReplicas") or 0),
                "last_predicted_demand": float(pa_status.get("lastPredictedDemand") or 0.0),
                "last_scale_time": pa_status.get("lastScaleTime"),
                "message": pa_status.get("message") or "",
            }

    return {
        "connected": True,
        "context": context,
        "error": None,
        "deployment": deployment,
        "pods": pods,
        "autoscaler": autoscaler,
    }
