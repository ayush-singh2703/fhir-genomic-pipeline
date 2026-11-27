"""Aggregates results/runs.csv across repeats and draws comparison charts.

  python experiments/analyze.py

Writes results/summary_table.csv (mean, std, n per system/scenario/workload)
and results/charts/<metric>.png (one grouped bar chart per metric).
"""
import argparse
import csv
import statistics
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SYSTEM_ORDER = ["A", "B", "B-AORA"]
SYSTEM_LABELS = {"A": "A: Docker + fixed", "B": "B: Kubernetes + fixed", "B-AORA": "B-AORA: Kubernetes + AORA"}
METRICS = [
    ("completion_rate", "Order completion rate"),
    ("mttr_first_completion_s", "MTTR: first completion after fault (s)"),
    ("throughput_recovery_s", "Throughput recovery time (s)"),
    ("max_lag_after_fault", "Max Kafka consumer lag after fault (all groups)"),
    ("max_processing_lag_after_fault", "Max Processing Service lag after fault (seen by AORA)"),
    ("latency_p95_ms", "End-to-end latency p95 (ms)"),
    ("pre_fault_latency_p95_ms", "Latency p95 before fault (ms)"),
    ("invalid_time_to_dlq_mean_ms", "Time to DLQ, invalid orders (ms)"),
    ("retries", "Retry attempts"),
    ("retries_critical_lag", "Retries made at critical lag"),
    ("lost", "Lost orders"),
    ("pending_in_kafka", "Orders still pending in Kafka"),
    ("dlq_valid", "Valid orders sent to DLQ"),
]


def to_float(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def aggregate(rows):
    groups = defaultdict(list)
    for row in rows:
        groups[(row["scenario"], row["workload"], row["system"])].append(row)
    table = []
    for (scenario, workload, system), runs in sorted(groups.items()):
        entry = {"scenario": scenario, "workload": workload, "system": system, "n": len(runs)}
        for metric, _ in METRICS:
            values = [v for v in (to_float(r.get(metric)) for r in runs) if v is not None]
            entry[f"{metric}_mean"] = round(statistics.fmean(values), 3) if values else None
            entry[f"{metric}_std"] = round(statistics.stdev(values), 3) if len(values) > 1 else None
            # Runs where the metric never happened (e.g. no recovery) are counted separately
            entry[f"{metric}_missing"] = len(runs) - len(values)
        table.append(entry)
    return table


def draw_charts(table, charts_dir):
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        print("matplotlib not installed; skipping charts")
        return
    charts_dir.mkdir(parents=True, exist_ok=True)
    keys = sorted({(e["scenario"], e["workload"]) for e in table})
    labels = [f"{s}\n({w})" for s, w in keys]
    for metric, title in METRICS:
        fig, ax = plt.subplots(figsize=(max(6, 1.8 * len(keys)), 4.5))
        width = 0.8 / len(SYSTEM_ORDER)
        for i, system in enumerate(SYSTEM_ORDER):
            means, errors = [], []
            for scenario, workload in keys:
                entry = next((e for e in table if e["scenario"] == scenario
                              and e["workload"] == workload and e["system"] == system), None)
                means.append(entry[f"{metric}_mean"] if entry and entry[f"{metric}_mean"] is not None else 0)
                errors.append(entry[f"{metric}_std"] if entry and entry[f"{metric}_std"] is not None else 0)
            positions = [k + (i - (len(SYSTEM_ORDER) - 1) / 2) * width for k in range(len(keys))]
            ax.bar(positions, means, width, yerr=errors, capsize=3, label=SYSTEM_LABELS[system])
        ax.set_xticks(range(len(keys)))
        ax.set_xticklabels(labels, fontsize=8)
        ax.set_title(title)
        ax.legend(fontsize=8)
        ax.grid(axis="y", alpha=0.3)
        fig.tight_layout()
        fig.savefig(charts_dir / f"{metric}.png", dpi=150)
        plt.close(fig)
    print(f"charts written to {charts_dir}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--results-dir", default=str(ROOT / "results"))
    args = parser.parse_args()
    results_dir = Path(args.results_dir)
    with open(results_dir / "runs.csv", newline="") as f:
        rows = list(csv.DictReader(f))
    table = aggregate(rows)
    with open(results_dir / "summary_table.csv", "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(table[0].keys()))
        writer.writeheader()
        writer.writerows(table)
    for entry in table:
        print(f"{entry['scenario']:<22} {entry['workload']:<10} {entry['system']:<7} n={entry['n']}  "
              f"completion={entry['completion_rate_mean']}  mttr={entry['mttr_first_completion_s_mean']}s  "
              f"max_lag={entry['max_lag_after_fault_mean']}  p95={entry['latency_p95_ms_mean']}ms  "
              f"retries={entry['retries_mean']}  lost={entry['lost_mean']}")
    print(f"table written to {results_dir / 'summary_table.csv'}")
    draw_charts(table, results_dir / "charts")


if __name__ == "__main__":
    main()
