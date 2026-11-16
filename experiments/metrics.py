"""Turns one run's raw data into the metrics from the proposal.

Inputs: orders exported from the database (status + stage timestamps),
HTTP submissions, lag samples, pipeline events (retries/DLQ), fault time.

Definitions:
- completion_rate: COMPLETED / accepted orders with a supported test code
  (orders with an unsupported code can never complete; they should reach the DLQ).
- lost: accepted orders that are neither COMPLETED, DLQ nor FAILED and are no
  longer waiting in Kafka (non-terminal orders minus the remaining lag).
- pending: non-terminal orders still waiting in Kafka at the end.
- mttr_first_completion_s: proposal definition. Seconds from the fault to the
  first completed order that was created after the fault.
- throughput_recovery_s: seconds from the fault until completions per 5 s
  window first return to 80% of the pre-fault rate.
- retries: failed delivery attempts minus DLQ decisions (the first failure of a
  message is not a retry).
"""
import statistics

TERMINAL = {"COMPLETED", "DLQ", "FAILED"}
INVALID_TEST_CODE = "GEN-UNSUPPORTED"
WINDOW_MS = 5000
RECOVERY_THRESHOLD = 0.8


def _percentile(values, pct):
    if not values:
        return None
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, round(pct / 100 * (len(ordered) - 1))))
    return ordered[index]


def _mean(values):
    return round(statistics.fmean(values), 1) if values else None


def _ms_to_s(value):
    return None if value is None else round(value / 1000, 2)


def _throughput_recovery_ms(completed_times, fault_ms):
    """Time until completions per window are back to 80% of the pre-fault rate."""
    if fault_ms is None or not completed_times:
        return None
    before = [t for t in completed_times if fault_ms - 60_000 <= t < fault_ms]
    if not before:
        return None
    baseline_per_window = len(before) / (60_000 / WINDOW_MS)
    if baseline_per_window <= 0:
        return None
    last = max(completed_times)
    window_start = fault_ms
    while window_start <= last:
        count = sum(1 for t in completed_times if window_start <= t < window_start + WINDOW_MS)
        # Skip the window containing the fault itself
        if window_start > fault_ms and count >= RECOVERY_THRESHOLD * baseline_per_window:
            return window_start - fault_ms
        window_start += WINDOW_MS
    return None


def compute(orders, submissions, lag_samples, events, fault_ms, final_lag, run_start_ms, run_end_ms):
    accepted_ids = {s["order_id"] for s in submissions if s["status_code"] == 201 and s["order_id"] is not None}
    orders = [o for o in orders if o["order_id"] in accepted_ids]
    valid = [o for o in orders if o["test_code"] != INVALID_TEST_CODE]
    invalid = [o for o in orders if o["test_code"] == INVALID_TEST_CODE]

    def count(rows, status):
        return sum(1 for o in rows if o["status"] == status)

    completed = [o for o in orders if o["status"] == "COMPLETED"]
    non_terminal = [o for o in orders if o["status"] not in TERMINAL]
    remaining_lag = final_lag or 0
    lost = max(0, len(non_terminal) - remaining_lag)

    latencies = [o["completed_at_ms"] - o["created_at_ms"] for o in completed
                 if o["completed_at_ms"] and o["created_at_ms"]]
    pre_fault_latencies = [o["completed_at_ms"] - o["created_at_ms"] for o in completed
                           if o["completed_at_ms"] and o["created_at_ms"]
                           and (fault_ms is None or o["completed_at_ms"] < fault_ms)]
    dlq_orders = [o for o in orders if o["status"] == "DLQ" and o["dlq_at_ms"] and o["created_at_ms"]]
    time_to_dlq = [o["dlq_at_ms"] - o["created_at_ms"] for o in dlq_orders]
    invalid_time_to_dlq = [o["dlq_at_ms"] - o["created_at_ms"] for o in dlq_orders
                           if o["test_code"] == INVALID_TEST_CODE]

    mttr_ms = None
    if fault_ms is not None:
        after = [o["completed_at_ms"] for o in completed
                 if o["created_at_ms"] and o["created_at_ms"] >= fault_ms and o["completed_at_ms"]]
        if after:
            mttr_ms = min(after) - fault_ms

    completed_times = [o["completed_at_ms"] for o in completed if o["completed_at_ms"]]
    lags_after_fault = [s["total"] for s in lag_samples if fault_ms is None or s["timestamp_ms"] >= fault_ms]

    failed_attempts = [e for e in events if e.get("type") == "FAILED_ATTEMPT"]
    dlq_events = [e for e in events if e.get("type") == "DLQ"]

    def retries_by(field):
        result = {}
        values = {e.get(field) for e in failed_attempts} | {e.get(field) for e in dlq_events}
        for value in sorted(values, key=str):
            fails = sum(1 for e in failed_attempts if e.get(field) == value)
            dlqs = sum(1 for e in dlq_events if e.get(field) == value)
            result[str(value)] = max(0, fails - dlqs)
        return result

    first_created = min((o["created_at_ms"] for o in orders if o["created_at_ms"]), default=None)
    last_completed = max(completed_times, default=None)
    throughput = None
    if first_created and last_completed and last_completed > first_created:
        throughput = round(len(completed) / ((last_completed - first_created) / 1000), 2)

    return {
        "submitted": len(submissions),
        "accepted": len(accepted_ids),
        "rejected": len(submissions) - len(accepted_ids),
        "accepted_valid": len(valid),
        "accepted_invalid": len(invalid),
        "completed": len(completed),
        "dlq": count(orders, "DLQ"),
        "dlq_valid": count(valid, "DLQ"),
        "dlq_invalid": count(invalid, "DLQ"),
        "failed": count(orders, "FAILED"),
        "non_terminal": len(non_terminal),
        "pending_in_kafka": len(non_terminal) - lost,
        "lost": lost,
        "completion_rate": round(count(valid, "COMPLETED") / len(valid), 4) if valid else None,
        "mttr_first_completion_s": _ms_to_s(mttr_ms),
        "throughput_recovery_s": _ms_to_s(_throughput_recovery_ms(completed_times, fault_ms)),
        "max_lag_after_fault": max(lags_after_fault) if lags_after_fault else None,
        "final_lag": final_lag,
        "latency_mean_ms": _mean(latencies),
        "latency_p50_ms": _percentile(latencies, 50),
        "latency_p95_ms": _percentile(latencies, 95),
        "latency_p99_ms": _percentile(latencies, 99),
        "pre_fault_latency_p95_ms": _percentile(pre_fault_latencies, 95),
        "time_to_dlq_mean_ms": _mean(time_to_dlq),
        "invalid_time_to_dlq_mean_ms": _mean(invalid_time_to_dlq),
        "failed_attempts": len(failed_attempts),
        "dlq_decisions": len(dlq_events),
        "retries": max(0, len(failed_attempts) - len(dlq_events)),
        "retries_by_priority": retries_by("priority"),
        "retries_by_failure_type": retries_by("failureType"),
        "throughput_orders_per_s": throughput,
        "duration_s": _ms_to_s(run_end_ms - run_start_ms),
    }
