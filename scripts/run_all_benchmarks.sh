#!/usr/bin/env bash

set -euo pipefail

DEPLOYMENT=${1:-local}
JOB=${2:-3}
REPETITIONS=${3:-5}
VARIANT=${4:-job${JOB}_baseline}
ALGORITHM=${5:-baseline}

if [[ "$ALGORITHM" == "*" || "$ALGORITHM" == "all" ]]; then
    algorithms=(
        baseline
        persistence
        partitioned
        broadcast
        no_self_join
        topk
        combined
    )
else
    algorithms=("$ALGORITHM")
fi

for run in $(seq 1 "$REPETITIONS"); do
    for algorithm in "${algorithms[@]}"; do

        if [[ "$ALGORITHM" == "*" || "$ALGORITHM" == "all" ]]; then
            label="${VARIANT}_${algorithm}"
        else
            label="$VARIANT"
        fi

        for mode in csv parquet cached; do

            bash scripts/run_benchmark.sh \
                "$DEPLOYMENT" \
                "$JOB" \
                "$mode" \
                "$label" \
                "$run" \
                "$algorithm"

        done
    done
done