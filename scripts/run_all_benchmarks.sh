#!/usr/bin/env bash

set -euo pipefail

DEPLOYMENT=${1:-local}
JOB=${2:-3}
REPETITIONS=${3:-5}
VARIANT=${4:-job${JOB}_baseline}
ALGORITHM=${5:-baseline}

for run in $(seq 1 "$REPETITIONS"); do

    for mode in csv parquet cached; do

        bash scripts/run_benchmark.sh \
        "$DEPLOYMENT" \
        "$JOB" \
        "$mode" \
        "$VARIANT" \
        "$run" \
        "$ALGORITHM"

    done

done