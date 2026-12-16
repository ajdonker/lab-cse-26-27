#!/usr/bin/env bash

set -euo pipefail

VARIANT=${1:-baseline}

shopt -s nullglob

for mode in csv parquet cached; do
    for log in benchmarks/logs/"${VARIANT}_${mode}_"*.log; do

        echo "Collecting metrics from $log"

        if ! python3 scripts/collect_metrics.py "$log" "$VARIANT"; then
            echo "WARNING: Failed to collect metrics from $log" >&2
        fi

    done
done