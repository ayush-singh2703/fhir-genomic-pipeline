#!/usr/bin/env bash
# Runs every scenario for one system, one after another.
#   bash experiments/run_all.sh A            (on docker-host)
#   bash experiments/run_all.sh B            (on the EKS runner host)
#   bash experiments/run_all.sh B-AORA       (on the EKS runner host)
# Optional: SKIP="none" bash experiments/run_all.sh A   to skip scenarios already done
set -u
SYSTEM="$1"
KEY_REPEATS=3      # none, processing-crash, db-outage
OTHER_REPEATS=1    # crash-after-db-write, mock-lab-crash
SKIP="${SKIP:-}"

COMMON="--patients-csv test-data/patient-ids-aws.csv --drain-timeout 600"
if [ "$SYSTEM" = "A" ]; then
  COMMON="$COMMON --compose-file docker-compose.aws.yml"
else
  COMMON="$COMMON --use-node-ip"
fi

run() {   # run <scenario> <repeats> [extra args]
  local scenario="$1" repeats="$2"; shift 2
  if [[ " $SKIP " == *" $scenario "* ]]; then echo "=== skipping $scenario"; return; fi
  echo "=== $(date +%H:%M:%S) $SYSTEM $scenario x$repeats"
  python experiments/run_experiment.py --system "$SYSTEM" --scenario "$scenario" \
    --repeats "$repeats" $COMMON "$@"
}

run none                 "$KEY_REPEATS"
run processing-crash     "$KEY_REPEATS"
run db-outage            "$KEY_REPEATS"
run crash-after-db-write "$OTHER_REPEATS"
run mock-lab-crash       "$OTHER_REPEATS" --workload stress --rate 50 --limit 5000
echo "=== $(date +%H:%M:%S) all scenarios finished for $SYSTEM"