#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
source .venv/bin/activate
export PYSPARK_PYTHON="$VIRTUAL_ENV/bin/python"
mkdir -p results/spark-events
# Giữ lịch sử Spark UI để chụp minh chứng sau khi job kết thúc.
export PYSPARK_SUBMIT_ARGS="--conf spark.eventLog.enabled=true --conf spark.eventLog.dir=file://$PWD/results/spark-events pyspark-shell"
python -m src.train_model "$@"
