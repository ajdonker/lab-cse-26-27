#!/usr/bin/env bash

set -euo pipefail

DEPLOYMENT=${1:-local}
JOB=${2:-3}
MODE=${3:-csv}
VARIANT=${4:-job${JOB}_baseline}
RUN=${5:-1}
ALGORITHM=${6:-baseline}

mkdir -p benchmarks/logs

TIMESTAMP=$(date +%Y%m%d_%H%M%S)

LOG="benchmarks/logs/${VARIANT}_${MODE}_${RUN}_${TIMESTAMP}.log"

echo "Deployment: $DEPLOYMENT"
echo "Job: $JOB"
echo "Input mode: $MODE"
echo "Variant: $VARIANT"
echo "Run: $RUN"
echo "Log: $LOG"

spark-submit \
    --class project.Main \
    ./build/libs/BigDataLab.jar \
    "$DEPLOYMENT" "$JOB" "$MODE" "$ALGORITHM" \
    2>&1 | tee "$LOG"