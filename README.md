# FHIR Genomic Order Pipeline

MSc Cloud Computing research project (NCI): fault tolerance of a FHIR genomic
test-order pipeline using AORA (Adaptive Order-Aware Retry Algorithm) for Kafka
retries, compared across three systems:

| System | Platform | Retry strategy | How it runs |
|---|---|---|---|
| A | Docker, no restart policy | Fixed exponential backoff | `docker-compose.yml` |
| B | Kubernetes, 2 replicas per service, no HPA | Fixed exponential backoff | `k8s/overlays/system-b` |
| B-AORA | Kubernetes, 2 replicas per service, no HPA | AORA | `k8s/overlays/system-b-aora` |

The same images, Kafka settings, topics (3 partitions), consumer threads,
resource limits, test data and workload are used everywhere. Only the platform
and `RETRY_STRATEGY` change.

## How an order flows

```
runner ──POST /orders/create──► Order Service ──GET Patient, POST ServiceRequest──► HAPI FHIR
                                     │ save CREATED (pipeline DB)
                                     ▼
                               order.created ──► Processing Service
                                                  1 validate test code   (permanent failure if unsupported)
                                                  2 PROCESSING            (DB)
                                                  3 specimen registry     (simulated transient/uncertain failures)
                                                  4 ROUTED_TO_LAB         (DB) ──► lab.requests ──► Mock Lab (delay)
                                                                                                       │
                                     COMPLETED (DB) ◄── Processing Service ◄── lab.acks ◄──────────────┘

failures ─► fixed retry or AORA ─► <topic>.dlq ─► DLQ status (DB)
retry/DLQ decisions ─► pipeline.events (read by the runner)
```

| Service | Folder | Port (Docker) | Package |
|---|---|---|---|
| Order Service | `order-service/` | 8080 | `genomicpipeline.orderservice` |
| Processing Service | `processing-service/` | 8082 | `genomicpipeline.processingservice` |
| Mock Lab Service | `mock-lab-service/` | 8083 | `genomicpipeline.mocklab` |
| HAPI FHIR | `docker-compose.fhir.yml` | 8081 | – |
| Kafka (external) | – | 29092 | – |
| Pipeline DB | – | 5433 | – |

## Retry strategies

**Fixed (Systems A and B):** Spring Kafka `DefaultErrorHandler`, 5 retries at
0.5 s, 1 s, 2 s, 4 s, 8 s, then the DLQ, for every kind of failure.

**AORA (System B-AORA):** the same handler with a per-message backoff chosen
from failure type, order priority and consumer lag
(`processing-service/.../retry/AoraPolicy.java`):

| Transient retries | Lag LOW (<100) | HIGH (100–499) | CRITICAL (≥500) |
|---|---|---|---|
| STAT | 10 | 7 | 4 |
| URGENT | 6 | 4 | 2 |
| ROUTINE | 2 | 1 | 0 |

Permanent failures (unsupported test code, malformed payload) go straight to
the DLQ. Uncertain failures get 2 retries (1 at critical lag).

## Fault scenarios

Mapped from the proposal's four scenarios to the three-service design.
Crashes use the same mechanism on both platforms: the runner sends a command on
the `fault.control` topic and one instance halts its own JVM (`Runtime.halt`).

| Runner scenario | What happens | Proposal scenario |
|---|---|---|
| `processing-crash` | one Processing Service instance crashes | Validator crash |
| `crash-after-db-write` | Processing crashes after the DB write, before the offset commit | Registrar crash |
| `mock-lab-crash` | one Mock Lab instance crashes (run with `--workload stress` for peak load) | Tracker crash |
| `db-outage` | pipeline DB stopped for 20 s, then started again | Database outage |
| `none` | no fault: baseline latency and throughput | – |

Background failures in every run: 5% transient and 1% uncertain failures in
the specimen-registry step, and 2% of orders use an unsupported test code.

---

## 1. Prerequisites (one time)

- Docker Desktop, with Kubernetes enabled for Systems B (Settings → Kubernetes)
- Python venv with the runner dependencies:
  ```bash
  source venv/bin/activate
  pip install -r experiments/requirements.txt
  ```
- If the old order database from earlier is still running, stop it (it uses port 5433):
  `docker rm -f order-postgres`

## 2. Local test: System A (Docker)

```bash
docker compose build              # first build downloads Maven dependencies (a few minutes)
docker compose up -d
docker compose ps                 # all containers should be running
```

HAPI keeps the 2,000 patients you already loaded (same Docker volume).

**Single-order check:**
```bash
curl -s -X POST http://localhost:8080/orders/create \
  -H "Content-Type: application/json" \
  -d '{"patientId":1000,"testCode":"GEN-WGS","priority":"URGENT","orderDate":"2026-11-01"}'
# a second later:
curl -s http://localhost:8080/internal/orders/export
```
The order should reach `"status":"COMPLETED"` with every stage timestamp set.

**Runner smoke test (50 orders):**
```bash
python experiments/run_experiment.py --system A --scenario none --limit 50 --rate 5
```

## 3. Local test: Systems B and B-AORA (Kubernetes)

Stop System A first so the two do not compete for CPU: `docker compose down`
(this keeps the data volumes).

```bash
kubectl config use-context docker-desktop
kubectl apply -k k8s/overlays/system-b
kubectl -n genomic-pipeline get pods -w      # wait until everything is Running/Ready
```
Images built by `docker compose build` are used directly
(`imagePullPolicy: IfNotPresent`). If Pods show `ImagePullBackOff`, Docker
Desktop's cluster is not sharing Docker's images; choose the "kubeadm" cluster
type in Docker Desktop's Kubernetes settings.

**Load the patients into the Kubernetes HAPI (one time; it starts empty):**
```bash
python load_patients.py test-data/patients/raw \
  --hapi-url http://localhost:30081/fhir --output test-data/patient-ids-k8s.csv
diff <(cut -d, -f2 test-data/patient-ids.csv) <(cut -d, -f2 test-data/patient-ids-k8s.csv) && echo "same IDs"
```

**Smoke test, then switch to AORA:**
```bash
python experiments/run_experiment.py --system B --scenario none --limit 50 --rate 5
kubectl apply -k k8s/overlays/system-b-aora      # only RETRY_STRATEGY changes
kubectl -n genomic-pipeline rollout status deployment/processing-service
python experiments/run_experiment.py --system B-AORA --scenario none --limit 50 --rate 5
```

## 4. Running the experiments

Each command does one complete run: prepare, workload, fault, drain, metrics.
Use at least 3 repeats per scenario and system, as in the proposal.

```bash
python experiments/run_experiment.py --system A --scenario processing-crash --repeats 3
python experiments/run_experiment.py --system A --scenario crash-after-db-write --repeats 3
python experiments/run_experiment.py --system A --scenario mock-lab-crash --workload stress --rate 50 --repeats 3
python experiments/run_experiment.py --system A --scenario db-outage --repeats 3
# repeat for --system B (overlay system-b) and --system B-AORA (overlay system-b-aora)
```

Useful options: `--rate` (orders/s, default 20), `--fault-at` (fraction of the
workload before the fault, default 0.3), `--db-outage-seconds` (default 20),
`--drain-timeout` (default 300 s), `--seed` (default 42; keep it fixed).

**Output per run** in `results/runs/<run-id>/`: `summary.json` (all metrics),
`orders.csv` (every order with stage timestamps), `submissions.csv`, `lag.csv`,
`events.csv` (every retry/DLQ decision), `resources.csv`, `run.log`.
Every run also appends one row to `results/runs.csv`.

**Compare the systems:**
```bash
python experiments/analyze.py
```
This writes `results/summary_table.csv` (mean, std and n per system and scenario)
and `results/charts/*.png`.

## Metrics (summary.json)

| Metric | Definition |
|---|---|
| `completion_rate` | COMPLETED / accepted orders with a supported test code |
| `mttr_first_completion_s` | fault → first completed order created after the fault (proposal definition) |
| `throughput_recovery_s` | fault → completions per 5 s back to 80% of the pre-fault rate |
| `max_lag_after_fault` | highest total consumer lag after the fault |
| `latency_p50/p95/p99_ms` | order created → COMPLETED |
| `lost` | not COMPLETED/DLQ/FAILED and no longer in Kafka |
| `pending_in_kafka` | not finished but still waiting in Kafka (not lost) |
| `invalid_time_to_dlq_mean_ms` | created → DLQ for unsupported-test orders |
| `retries` | retry attempts (from `pipeline.events`), also split by priority and failure type |
| `dlq_valid` | valid orders that ended in the DLQ (retry budget ran out) |

With no restart policy in System A, a crashed service stays down. Its
unprocessed orders appear as `pending_in_kafka` and MTTR is empty
(no recovery during the run).

## Fixed synthetic dataset

Generated once with Synthea v4.0.0 and reused for every run:

```bash
java -jar synthea-with-dependencies.jar -p 2000 \
  --exporter.fhir.export true \
  --exporter.fhir.use_us_core_ig false \
  --exporter.years_of_history 5 \
  Massachusetts
```

2,313 records (2,000 alive, 313 deceased). The loader skips deceased patients,
so HAPI holds 2,000. Workloads (`experiments/workload.py`, seed 42):
realistic = 2,760 orders (1/2/3 orders for 70/22/8% of patients),
stress = 10,000 orders; priorities 65% routine / 25% urgent / 10% stat.

## Moving to AWS (after local testing)

- **System A:** EC2 instance with Docker; copy the repo and HAPI data, then
  `docker compose build && docker compose up -d`. Run the runner on the instance.
- **Systems B / B-AORA:** push the three images to ECR, change `image:` in
  `k8s/base/*-service.yaml` to the ECR URIs, set Kafka's EXTERNAL advertised
  listener in `k8s/base/kafka.yaml` to an address the runner can reach, then
  `kubectl apply -k`. Use the same instance type as System A for the worker nodes.
