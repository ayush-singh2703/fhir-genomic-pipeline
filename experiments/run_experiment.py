"""Runs one experiment: workload + fault injection + metrics, for one system.

Examples (run from the repository root, with the system already deployed):

  # quick smoke test against System A (Docker)
  python experiments/run_experiment.py --system A --scenario none --limit 50 --rate 5

  # one full run
  python experiments/run_experiment.py --system B-AORA --scenario processing-crash

  # three repeats of one scenario
  python experiments/run_experiment.py --system A --scenario db-outage --repeats 3

Each run writes results/runs/<run-id>/ (summary.json, orders.csv, submissions.csv,
lag.csv, events.csv, resources.csv) and appends one row to results/runs.csv.

Scenarios (mapped from the proposal to the three-service design):
  none                  no fault (baseline latency/throughput)
  processing-crash      Processing Service crashes under medium load   (proposal: Validator crash)
  crash-after-db-write  Processing Service crashes after the DB write,
                        before the Kafka offset commit                  (proposal: Registrar crash)
  mock-lab-crash        Mock Lab crashes; use --workload stress for peak (proposal: Tracker crash)
  db-outage             pipeline database down for --db-outage-seconds   (proposal: Database outage)
"""
import argparse
import csv
import datetime as dt
import json
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import requests

sys.path.insert(0, str(Path(__file__).resolve().parent))
import kafka_tools  # noqa: E402
import metrics  # noqa: E402
import workload  # noqa: E402
from platforms import DockerPlatform, KubernetesPlatform  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]

SYSTEMS = {
    # system: (platform, retry strategy)
    "A": ("docker", "FIXED"),
    "B": ("kubernetes", "FIXED"),
    "B-AORA": ("kubernetes", "AORA"),
}
DEFAULT_ENDPOINTS = {
    "docker": {"order_url": "http://localhost:8080", "kafka": "localhost:29092"},
    "kubernetes": {"order_url": "http://localhost:30080", "kafka": "localhost:30092"},
}
SCENARIOS = ["none", "processing-crash", "crash-after-db-write", "mock-lab-crash", "db-outage"]
TERMINAL_STATUSES = {"COMPLETED", "DLQ", "FAILED"}


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--system", required=True, choices=SYSTEMS.keys())
    parser.add_argument("--scenario", default="none", choices=SCENARIOS)
    parser.add_argument("--workload", default="realistic", choices=["realistic", "stress"])
    parser.add_argument("--rate", type=float, default=20.0, help="orders per second (default 20)")
    parser.add_argument("--limit", type=int, help="send only the first N orders (smoke tests)")
    parser.add_argument("--repeats", type=int, default=1)
    parser.add_argument("--fault-at", type=float, default=0.3,
                        help="inject the fault after this fraction of orders is sent (default 0.3)")
    parser.add_argument("--db-outage-seconds", type=int, default=20)
    parser.add_argument("--drain-timeout", type=int, default=300,
                        help="max seconds to wait for in-flight orders after the load ends")
    parser.add_argument("--invalid-rate", type=float, default=0.02,
                        help="share of orders with an unsupported test code (default 0.02)")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--workers", type=int, default=16, help="parallel HTTP senders")
    parser.add_argument("--patients-csv", default=str(ROOT / "test-data" / "patient-ids.csv"))
    parser.add_argument("--results-dir", default=str(ROOT / "results"))
    parser.add_argument("--order-url", help="override the Order Service URL")
    parser.add_argument("--kafka", help="override the Kafka bootstrap address")
    parser.add_argument("--namespace", default="genomic-pipeline")
    parser.add_argument("--compose-file", default="docker-compose.yml",
                        help="System A compose file, relative to the repo root "
                             "(use docker-compose.aws.yml on AWS)")
    parser.add_argument("--use-node-ip", action="store_true",
                        help="Kubernetes only: reach the Order Service and Kafka on the "
                             "worker node's IP (use on EKS, where the runner is a separate machine)")
    parser.add_argument("--keep-broker", action="store_true",
                        help="do not start each run with a fresh Kafka broker")
    parser.add_argument("--skip-prepare", action="store_true",
                        help="do not restart/check services before the run")
    return parser.parse_args()


def build_platform(args):
    platform_name, strategy = SYSTEMS[args.system]
    endpoints = DEFAULT_ENDPOINTS[platform_name]
    order_url = args.order_url or endpoints["order_url"]
    kafka = args.kafka or endpoints["kafka"]
    if platform_name == "kubernetes" and args.use_node_ip:
        # EKS: the runner is on another machine, so reach the NodePorts on the
        # worker node's private IP (looked up fresh, since nodes are recreated)
        node_ip = subprocess.run(
            ["kubectl", "get", "nodes", "-o",
             "jsonpath={.items[0].status.addresses[?(@.type==\"InternalIP\")].address}"],
            capture_output=True, text=True, check=True).stdout.strip()
        order_url = args.order_url or f"http://{node_ip}:30080"
        kafka = args.kafka or f"{node_ip}:30092"
        print(f"Kubernetes node IP {node_ip}: Order Service {order_url}, Kafka {kafka}", flush=True)
    if platform_name == "docker":
        return DockerPlatform(order_url, kafka, ROOT / args.compose_file, retry_strategy=strategy)
    return KubernetesPlatform(order_url, kafka, namespace=args.namespace)


class LoadSender:
    """Sends orders at a fixed rate from a thread pool and records every response."""

    def __init__(self, order_url, workers):
        self.order_url = order_url
        self.local = threading.local()
        self.executor = ThreadPoolExecutor(max_workers=workers)
        self.results = []
        self.lock = threading.Lock()

    def _session(self):
        if not hasattr(self.local, "session"):
            self.local.session = requests.Session()
        return self.local.session

    def _send(self, planned):
        body = {
            "patientId": planned.patient_id,
            "testCode": planned.test_code,
            "priority": planned.priority,
            "orderDate": dt.date.today().isoformat(),
        }
        sent_ms = int(time.time() * 1000)
        status_code, order_id = None, None
        try:
            response = self._session().post(f"{self.order_url}/orders/create", json=body, timeout=15)
            status_code = response.status_code
            if status_code == 201:
                order_id = response.json().get("orderId")
        except requests.RequestException as e:
            status_code = f"error:{type(e).__name__}"
        with self.lock:
            self.results.append({
                "sequence": planned.sequence,
                "patient_id": planned.patient_id,
                "test_code": planned.test_code,
                "priority": planned.priority,
                "sent_ms": sent_ms,
                "response_ms": int(time.time() * 1000) - sent_ms,
                "status_code": status_code,
                "order_id": order_id,
            })

    def submit(self, planned):
        self.executor.submit(self._send, planned)

    def wait(self):
        self.executor.shutdown(wait=True)


def inject_fault(scenario, platform, outage_seconds, log):
    """Starts the fault and returns its timestamp (ms). The DB outage runs in the background."""
    if scenario == "processing-crash":
        return kafka_tools.send_fault_command(platform.kafka_bootstrap, "processing-service", "CRASH")
    if scenario == "crash-after-db-write":
        return kafka_tools.send_fault_command(platform.kafka_bootstrap, "processing-service", "CRASH_AFTER_DB_WRITE")
    if scenario == "mock-lab-crash":
        return kafka_tools.send_fault_command(platform.kafka_bootstrap, "mock-lab-service", "CRASH")
    if scenario == "db-outage":
        fault_ms = int(time.time() * 1000)

        def outage():
            platform.stop_database()
            log(f"database stopped for {outage_seconds}s")
            time.sleep(outage_seconds)
            platform.start_database()
            log("database started again")

        threading.Thread(target=outage, daemon=True).start()
        return fault_ms
    return None


def export_orders(order_url):
    response = requests.get(f"{order_url}/internal/orders/export", timeout=60)
    response.raise_for_status()
    return response.json()


def wait_for_drain(order_url, accepted_ids, lag_sampler, timeout_s, log):
    """Waits until every accepted order is terminal, or nothing changes for 60 s, or timeout."""
    deadline = time.time() + timeout_s
    last_signature, unchanged_since = None, time.time()
    while time.time() < deadline:
        try:
            rows = [r for r in export_orders(order_url) if r["order_id"] in accepted_ids]
        except requests.RequestException:
            time.sleep(5)
            continue
        terminal = sum(1 for r in rows if r["status"] in TERMINAL_STATUSES)
        log(f"draining: {terminal}/{len(accepted_ids)} terminal, lag={lag_sampler.latest_total()}")
        if terminal >= len(accepted_ids):
            return
        signature = (terminal, lag_sampler.latest_total())
        if signature != last_signature:
            last_signature, unchanged_since = signature, time.time()
        elif time.time() - unchanged_since > 60:
            log("no progress for 60 s, stopping the drain (remaining orders count as pending/lost)")
            return
        time.sleep(5)
    log("drain timeout reached")


def write_csv(path, rows):
    if not rows:
        path.write_text("")
        return
    fieldnames = sorted({key for row in rows for key in row})
    with open(path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def append_summary(results_dir, summary):
    path = results_dir / "runs.csv"
    flat = {k: (json.dumps(v) if isinstance(v, dict) else v) for k, v in summary.items()}
    if path.exists() and path.stat().st_size > 0:
        # Write the row under the file's existing header, so columns never shift
        with open(path, newline="") as f:
            header = next(csv.reader(f))
        if set(flat) - set(header):
            raise RuntimeError(f"{path} has an older header; run experiments/backfill_lag_metrics.py first")
        with open(path, "a", newline="") as f:
            csv.DictWriter(f, fieldnames=header, restval="").writerow(flat)
        return
    with open(path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(flat.keys()))
        writer.writeheader()
        writer.writerow(flat)


def run_once(args, repeat_index):
    platform = build_platform(args)
    _, strategy = SYSTEMS[args.system]
    run_id = f"{dt.datetime.now():%Y%m%d-%H%M%S}_{args.system}_{args.scenario}_{args.workload}_r{repeat_index}"
    run_dir = Path(args.results_dir) / "runs" / run_id
    run_dir.mkdir(parents=True, exist_ok=True)

    def log(message):
        line = f"[{dt.datetime.now():%H:%M:%S}] {message}"
        print(line, flush=True)
        with open(run_dir / "run.log", "a") as f:
            f.write(line + "\n")

    log(f"run {run_id}")
    if not args.skip_prepare:
        log(f"preparing {platform.name} platform")
        platform.prepare(fresh_broker=not args.keep_broker)

    # Clean slate: let anything left in Kafka from earlier runs drain, then
    # empty the orders table (IDs keep increasing, so old messages never match)
    lag_reader = kafka_tools.LagReader(platform.kafka_bootstrap)
    for _ in range(90):
        if lag_reader.all_lags()["total"] == 0:
            break
        time.sleep(2)
    else:
        log("warning: Kafka lag from an earlier run did not reach 0")
    lag_reader.close()
    requests.delete(f"{platform.order_url}/internal/orders", timeout=30).raise_for_status()

    patients = workload.load_patient_ids(args.patients_csv)
    planned = workload.build_workload(patients, args.workload, args.seed, args.invalid_rate, args.limit)
    log(f"workload: {workload.describe(planned)}")
    fault_index = int(len(planned) * args.fault_at) if args.scenario != "none" else None

    lag_sampler = kafka_tools.LagSampler(platform.kafka_bootstrap)
    event_collector = kafka_tools.PipelineEventCollector(platform.kafka_bootstrap)
    resource_samples = []
    stop_resources = threading.Event()

    def sample_resources():
        while not stop_resources.is_set():
            now_ms = int(time.time() * 1000)
            for sample in platform.sample_resources():
                resource_samples.append({"timestamp_ms": now_ms, **sample})
            stop_resources.wait(5)

    lag_sampler.start()
    event_collector.start()
    threading.Thread(target=sample_resources, daemon=True).start()

    run_start_ms = int(time.time() * 1000)
    fault_ms = None
    sender = LoadSender(platform.order_url, args.workers)
    start = time.time()
    for index, order in enumerate(planned):
        if index == fault_index:
            fault_ms = inject_fault(args.scenario, platform, args.db_outage_seconds, log)
            log(f"FAULT injected: {args.scenario} after {index} orders")
        target = start + index / args.rate
        delay = target - time.time()
        if delay > 0:
            time.sleep(delay)
        sender.submit(order)
    sender.wait()
    log(f"load finished: {len(sender.results)} orders sent")

    accepted_ids = {r["order_id"] for r in sender.results if r["status_code"] == 201}
    wait_for_drain(platform.order_url, accepted_ids, lag_sampler, args.drain_timeout, log)

    final_lag = lag_sampler.latest_total()
    lag_sampler.stop()
    event_collector.stop()
    stop_resources.set()
    run_end_ms = int(time.time() * 1000)

    orders = export_orders(platform.order_url)
    summary = {
        "run_id": run_id,
        "system": args.system,
        "platform": platform.name,
        "retry_strategy": strategy,
        "scenario": args.scenario,
        "workload": args.workload,
        "rate": args.rate,
        "repeat": repeat_index,
        "seed": args.seed,
        "fault_at_ms": fault_ms,
        **metrics.compute(orders, sender.results, lag_sampler.samples, event_collector.events,
                          fault_ms, final_lag, run_start_ms, run_end_ms),
    }

    (run_dir / "summary.json").write_text(json.dumps(summary, indent=2))
    write_csv(run_dir / "orders.csv", orders)
    write_csv(run_dir / "submissions.csv", sender.results)
    write_csv(run_dir / "lag.csv", lag_sampler.samples)
    write_csv(run_dir / "events.csv", event_collector.events)
    write_csv(run_dir / "resources.csv", resource_samples)
    append_summary(Path(args.results_dir), summary)

    log(f"completion rate {summary['completion_rate']}, MTTR {summary['mttr_first_completion_s']} s, "
        f"lost {summary['lost']}, pending {summary['pending_in_kafka']}, retries {summary['retries']}, "
        f"DLQ {summary['dlq']} ({summary['dlq_invalid']} invalid)")
    log(f"max lag after fault: all groups {summary['max_lag_after_fault']}, "
        f"processing (AORA) {summary['max_processing_lag_after_fault']}, "
        f"mock lab {summary['max_mock_lab_lag_after_fault']}; "
        f"retries by lag band {summary['retries_by_lag_band']}")
    log(f"results in {run_dir}")
    return summary


def main():
    args = parse_args()
    for repeat_index in range(1, args.repeats + 1):
        run_once(args, repeat_index)


if __name__ == "__main__":
    main()
