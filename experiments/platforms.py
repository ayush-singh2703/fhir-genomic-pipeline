"""Platform adapters: everything that differs between Docker (System A) and
Kubernetes (Systems B and B-AORA) lives here, so the experiment logic is identical.

Crashes are NOT done here: they go through the fault.control Kafka topic and
are carried out by the service itself (Runtime.halt), the same way on both
platforms. Only the database outage needs the platform tooling.
"""
import json
import subprocess
import time

import requests


def _run(command, check=True):
    result = subprocess.run(command, capture_output=True, text=True)
    if check and result.returncode != 0:
        raise RuntimeError(f"{' '.join(command)} failed: {result.stderr.strip()}")
    return result.stdout


class Platform:
    name = "base"

    def __init__(self, order_url, kafka_bootstrap):
        self.order_url = order_url.rstrip("/")
        self.kafka_bootstrap = kafka_bootstrap

    def prepare(self, fresh_broker=True):
        """Bring every service back to a healthy state before a run.

        fresh_broker: start from an empty Kafka broker (Kafka keeps its log in
        the container's /tmp, so recreating it clears every topic and consumer
        offset), then restart the services so they reconnect and recreate their
        topics. Without this, a run that ends with orders still in Kafka (e.g.
        System A after a crash) leaves a backlog that the next run inherits.
        """
        raise NotImplementedError

    def stop_database(self):
        raise NotImplementedError

    def start_database(self):
        raise NotImplementedError

    def sample_resources(self):
        """Returns a list of {service, cpu_percent, memory_mb}; empty if unavailable."""
        return []

    def wait_for_order_service(self, timeout_s=300):
        deadline = time.time() + timeout_s
        while time.time() < deadline:
            try:
                if requests.get(f"{self.order_url}/actuator/health/readiness", timeout=3).status_code == 200:
                    return
            except requests.RequestException:
                pass
            time.sleep(3)
        raise RuntimeError(f"Order Service not ready at {self.order_url} after {timeout_s}s")


class DockerPlatform(Platform):
    """System A. No restart policy: a crashed container stays down for the run."""
    name = "docker"
    DATABASE_CONTAINER = "pipeline-db"
    HEALTH_URLS = ["http://localhost:8082/actuator/health/readiness",
                   "http://localhost:8083/actuator/health/readiness"]

    def __init__(self, order_url, kafka_bootstrap, compose_file, retry_strategy="FIXED"):
        super().__init__(order_url, kafka_bootstrap)
        self.compose_file = compose_file
        self.retry_strategy = retry_strategy

    def prepare(self, fresh_broker=True):
        # Restarts anything a previous run crashed; does not rebuild images
        env_prefix = ["env", f"RETRY_STRATEGY={self.retry_strategy}"]
        compose = ["docker", "compose", "-f", str(self.compose_file)]
        if fresh_broker:
            # Removes the containers (not the pipeline-db volume); Kafka comes back empty
            _run(env_prefix + compose + ["down"])
        _run(env_prefix + compose + ["up", "-d"])
        self.wait_for_order_service()
        for url in self.HEALTH_URLS:
            deadline = time.time() + 180
            while time.time() < deadline:
                try:
                    if requests.get(url, timeout=3).status_code == 200:
                        break
                except requests.RequestException:
                    pass
                time.sleep(3)

    def stop_database(self):
        _run(["docker", "stop", self.DATABASE_CONTAINER])

    def start_database(self):
        _run(["docker", "start", self.DATABASE_CONTAINER])

    def sample_resources(self):
        try:
            output = _run(["docker", "stats", "--no-stream", "--format", "{{json .}}"])
        except Exception:
            return []
        samples = []
        for line in output.splitlines():
            try:
                stat = json.loads(line)
                memory = stat["MemUsage"].split("/")[0].strip()
                samples.append({
                    "service": stat["Name"],
                    "cpu_percent": float(stat["CPUPerc"].rstrip("%")),
                    "memory_mb": _to_megabytes(memory),
                })
            except (KeyError, ValueError, json.JSONDecodeError):
                continue
        return samples


class KubernetesPlatform(Platform):
    """Systems B and B-AORA. Kubernetes restarts crashed containers itself."""
    name = "kubernetes"
    DEPLOYMENTS = ["kafka", "pipeline-db", "hapi-fhir", "order-service", "processing-service", "mock-lab-service"]
    APP_DEPLOYMENTS = ["order-service", "processing-service", "mock-lab-service"]

    def __init__(self, order_url, kafka_bootstrap, namespace="genomic-pipeline"):
        super().__init__(order_url, kafka_bootstrap)
        self.namespace = namespace

    def _kubectl(self, *args, check=True):
        return _run(["kubectl", "-n", self.namespace, *args], check=check)

    def prepare(self, fresh_broker=True):
        # Make sure the database is back after a previous outage run
        self._kubectl("scale", "deployment/pipeline-db", "--replicas=1")
        if fresh_broker:
            # New Kafka Pod = empty broker; then restart the services so they reconnect
            self._kubectl("delete", "pod", "-l", "app=kafka", "--wait=true")
            self._kubectl("rollout", "status", "deployment/kafka", "--timeout=300s")
            self._kubectl("wait", "--for=condition=Ready", "pod", "-l", "app=kafka", "--timeout=300s")
            for deployment in self.APP_DEPLOYMENTS:
                self._kubectl("rollout", "restart", f"deployment/{deployment}")
        # On AWS, HAPI runs outside the cluster (data-host), so only wait for
        # the deployments that actually exist in this namespace
        existing = set(self._kubectl("get", "deployments", "-o", "name").split())
        for deployment in self.DEPLOYMENTS:
            if f"deployment.apps/{deployment}" in existing:
                self._kubectl("rollout", "status", f"deployment/{deployment}", "--timeout=300s")
        self._kubectl("wait", "--for=condition=Ready", "pod", "--all", "--timeout=300s")
        self.wait_for_order_service()

    def stop_database(self):
        self._kubectl("scale", "deployment/pipeline-db", "--replicas=0")

    def start_database(self):
        self._kubectl("scale", "deployment/pipeline-db", "--replicas=1")

    def sample_resources(self):
        # Needs metrics-server; returns nothing if it is not installed
        try:
            output = self._kubectl("top", "pods", "--no-headers", check=True)
        except Exception:
            return []
        samples = []
        for line in output.splitlines():
            parts = line.split()
            if len(parts) < 3:
                continue
            try:
                samples.append({
                    "service": parts[0],
                    "cpu_percent": float(parts[1].rstrip("m")) / 10.0,  # millicores -> % of one core
                    "memory_mb": _to_megabytes(parts[2]),
                })
            except ValueError:
                continue
        return samples


def _to_megabytes(text):
    text = text.strip()
    units = {"KiB": 1 / 1024, "MiB": 1, "GiB": 1024, "kB": 1 / 1000, "MB": 1, "GB": 1000,
             "Ki": 1 / 1024, "Mi": 1, "Gi": 1024, "B": 1 / (1024 * 1024)}
    for unit in sorted(units, key=len, reverse=True):
        if text.endswith(unit):
            return round(float(text[: -len(unit)]) * units[unit], 1)
    return round(float(text), 1)
