"""Deterministic order workloads built from the fixed Synthea patient IDs.

Realistic workload: every patient gets 1-3 orders (70% / 22% / 8%),
about 2,760 orders for 2,000 patients.
Stress workload: 10,000 orders resampled from the same patients
(synthetic replay load, not a second cohort).

Priority mix for both: 65% routine, 25% urgent, 10% stat.
A small share of orders use an unsupported test code. They pass the Order
Service but fail permanently in the Processing Service, which is what
separates AORA (straight to DLQ) from the fixed baseline (retries them).
The same seed always gives the same workload, so all systems get identical traffic.
"""
import csv
import random
from dataclasses import dataclass

SUPPORTED_TEST_CODES = ["GEN-WGS", "GEN-WES", "GEN-BRCA", "GEN-CFTR", "GEN-PGX", "GEN-ONCO"]
INVALID_TEST_CODE = "GEN-UNSUPPORTED"

PRIORITIES = ["ROUTINE", "URGENT", "STAT"]
PRIORITY_WEIGHTS = [65, 25, 10]

ORDERS_PER_PATIENT_SHARES = [(1, 0.70), (2, 0.22), (3, 0.08)]
STRESS_ORDER_COUNT = 10_000


@dataclass(frozen=True)
class PlannedOrder:
    sequence: int
    patient_id: int
    test_code: str
    priority: str

    @property
    def is_invalid(self) -> bool:
        return self.test_code == INVALID_TEST_CODE


def load_patient_ids(csv_path):
    with open(csv_path, newline="") as f:
        return [int(row["hapi_patient_id"]) for row in csv.DictReader(f)]


def _realistic_patient_pool(patient_ids, rng):
    patients = list(patient_ids)
    rng.shuffle(patients)
    pool = []
    start = 0
    for index, (orders_each, share) in enumerate(ORDERS_PER_PATIENT_SHARES):
        if index == len(ORDERS_PER_PATIENT_SHARES) - 1:
            group = patients[start:]
        else:
            count = round(len(patients) * share)
            group = patients[start:start + count]
            start += count
        for patient_id in group:
            pool.extend([patient_id] * orders_each)
    return pool


def build_workload(patient_ids, kind="realistic", seed=42, invalid_rate=0.02, limit=None):
    """Returns a shuffled list of PlannedOrder. limit trims it for smoke tests."""
    rng = random.Random(seed)
    if kind == "realistic":
        pool = _realistic_patient_pool(patient_ids, rng)
    elif kind == "stress":
        pool = [rng.choice(patient_ids) for _ in range(STRESS_ORDER_COUNT)]
    else:
        raise ValueError(f"Unknown workload: {kind}")

    rng.shuffle(pool)
    orders = []
    for sequence, patient_id in enumerate(pool):
        priority = rng.choices(PRIORITIES, weights=PRIORITY_WEIGHTS)[0]
        if rng.random() < invalid_rate:
            test_code = INVALID_TEST_CODE
        else:
            test_code = rng.choice(SUPPORTED_TEST_CODES)
        orders.append(PlannedOrder(sequence, patient_id, test_code, priority))

    if limit:
        orders = orders[:limit]
    return orders


def describe(orders):
    by_priority = {p: sum(1 for o in orders if o.priority == p) for p in PRIORITIES}
    return {
        "orders": len(orders),
        "patients": len({o.patient_id for o in orders}),
        "invalid": sum(1 for o in orders if o.is_invalid),
        **{f"priority_{p.lower()}": n for p, n in by_priority.items()},
    }
