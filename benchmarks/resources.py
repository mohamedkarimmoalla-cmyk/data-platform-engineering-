"""Container CPU / memory sampling through the Docker Engine API (optional).

Requires the Docker socket to be mounted (the ``benchmark`` Compose service does this).
When unavailable, resource sampling is skipped and reported as such.
"""

from __future__ import annotations

import logging
import threading
import time
from typing import Any

logger = logging.getLogger(__name__)


def cpu_percent(stats: dict[str, Any]) -> float | None:
    """CPU usage in percent of one core (docker stats semantics, 200% = 2 cores)."""
    cpu, pre = stats.get("cpu_stats", {}), stats.get("precpu_stats", {})
    cpu_delta = cpu.get("cpu_usage", {}).get("total_usage", 0) - pre.get("cpu_usage", {}).get(
        "total_usage", 0
    )
    system_delta = cpu.get("system_cpu_usage", 0) - pre.get("system_cpu_usage", 0)
    online = cpu.get("online_cpus") or len(cpu.get("cpu_usage", {}).get("percpu_usage") or []) or 1
    if cpu_delta <= 0 or system_delta <= 0:
        return None
    return cpu_delta / system_delta * online * 100.0


def memory_mb(stats: dict[str, Any]) -> float | None:
    mem = stats.get("memory_stats", {})
    usage = mem.get("usage")
    if usage is None:
        return None
    cache = (mem.get("stats") or {}).get("inactive_file", 0)
    return (usage - cache) / 1024 / 1024


class ResourceSampler:
    """Samples every container of the Compose project in background threads."""

    def __init__(self, project: str = "reti", interval: float = 5.0) -> None:
        self.project = project
        self.interval = interval
        self.samples: list[dict[str, Any]] = []
        self.available = False
        self.host: dict[str, Any] = {}
        self._stop = threading.Event()
        self._threads: list[threading.Thread] = []
        self._lock = threading.Lock()

    def start(self) -> None:
        try:
            import docker

            client = docker.from_env(timeout=10)
            info = client.info()
            self.host = {
                "docker_cpus": info.get("NCPU"),
                "docker_memory_gb": round(info.get("MemTotal", 0) / 1024**3, 1),
                "kernel": info.get("KernelVersion"),
                "os": info.get("OperatingSystem"),
                "server_version": info.get("ServerVersion"),
            }
            containers = client.containers.list(
                filters={"label": f"com.docker.compose.project={self.project}"}
            )
        except Exception as exc:
            logger.warning("docker API unavailable; resource sampling disabled: %s", exc)
            return
        self.available = True
        for container in containers:
            thread = threading.Thread(target=self._loop, args=(container,), daemon=True)
            thread.start()
            self._threads.append(thread)

    def _loop(self, container: Any) -> None:
        name = container.labels.get("com.docker.compose.service", container.name)
        while not self._stop.is_set():
            try:
                stats = container.stats(stream=False)
                sample = {
                    "t": time.time(),
                    "service": name,
                    "cpu_pct": cpu_percent(stats),
                    "mem_mb": memory_mb(stats),
                }
                with self._lock:
                    self.samples.append(sample)
            except Exception:  # container stopped / API hiccup
                pass
            self._stop.wait(self.interval)

    def stop(self) -> None:
        self._stop.set()
        for thread in self._threads:
            thread.join(timeout=15)

    def summary(self, start: float, end: float) -> dict[str, dict[str, float]]:
        per_service: dict[str, dict[str, list[float]]] = {}
        for s in self.samples:
            if start <= s["t"] <= end:
                entry = per_service.setdefault(s["service"], {"cpu": [], "mem": []})
                if s["cpu_pct"] is not None:
                    entry["cpu"].append(s["cpu_pct"])
                if s["mem_mb"] is not None:
                    entry["mem"].append(s["mem_mb"])
        result = {}
        for service, values in sorted(per_service.items()):
            cpu, mem = values["cpu"], values["mem"]
            result[service] = {
                "cpu_avg_pct": round(sum(cpu) / len(cpu), 1) if cpu else None,
                "cpu_max_pct": round(max(cpu), 1) if cpu else None,
                "mem_avg_mb": round(sum(mem) / len(mem)) if mem else None,
                "mem_max_mb": round(max(mem)) if mem else None,
            }
        return result
