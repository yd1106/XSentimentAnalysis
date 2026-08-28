#!/usr/bin/env bash
# run_all.sh — one command to run the whole demo: Kafka + all three notebooks + dashboard.
#
#   bash run_all.sh              # 10-minute demo run
#   bash run_all.sh 300          # 5-minute demo run
#
# Requires (see README.md): the dataset already downloaded, and setup_vm.sh
# already run at least once so Java/Spark/Kafka/Jupyter are wired up.
#
# What it does, in order:
#   1. Checks the dataset and trained model are present.
#   2. Runs setup_vm.sh (safe to re-run; fixes env issues, changes nothing if
#      everything is already OK).
#   3. Resets Kafka topics and the streaming checkpoint for a clean run.
#   4. Starts C_streaming_analytics.ipynb headlessly in the background.
#   5. Waits 90s for its streaming queries to come up.
#   6. Starts B_producer.ipynb and B_monitor.ipynb headlessly, bounded to the
#      demo length (default 600s) instead of running forever.
#   7. Starts the dashboard and prints its URL.
#
# Executed notebook copies land in runs/, logs in logs/. The dashboard is left
# running after the demo notebooks finish — Ctrl-C this script at any time to
# stop everything, notebooks and dashboard included.

set -uo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"

DEMO_SECONDS="${1:-600}"

echo "=== 1/6 preflight ==="
if [ ! -f "data/training.1600000.processed.noemoticon.csv" ]; then
    echo "ERROR: dataset missing at data/training.1600000.processed.noemoticon.csv"
    echo "       See README.md, section 'Get the dataset'."
    exit 1
fi
if [ ! -d "models/sentiment_pipeline_model" ]; then
    echo "ERROR: trained model missing at models/sentiment_pipeline_model"
    exit 1
fi
echo "dataset and model OK."

echo
echo "=== 2/6 environment check/repair (setup_vm.sh) ==="
bash setup_vm.sh || { echo "setup_vm.sh failed - see output above"; exit 1; }

echo
echo "=== 3/6 Kafka: clean start ==="
bash start_kafka.sh --reset
rm -rf checkpoints/classified_sink

mkdir -p logs runs

NB_PIDS=()
DASH_PID=""

stop_all() {
    echo
    echo "=== stopping everything (notebooks + dashboard) ==="
    for pid in "${NB_PIDS[@]}"; do
        kill "$pid" 2>/dev/null || true
    done
    [ -n "$DASH_PID" ] && kill "$DASH_PID" 2>/dev/null || true
    exit 130
}
trap stop_all INT TERM

echo
echo "=== 4/6 starting C_streaming_analytics (classifier, headless) ==="
nohup bash run_notebook.sh --kafka --timeout 3600 notebooks/C_streaming_analytics.ipynb \
    > logs/C_streaming_analytics.log 2>&1 &
NB_PIDS+=("$!")

echo "waiting 90s for C's streaming queries to come up before the producer starts"
echo "(it reads startingOffsets=latest, so anything sent earlier would be missed)..."
sleep 90

echo
echo "=== 5/6 starting B_producer + B_monitor (${DEMO_SECONDS}s demo run) ==="
nohup bash run_notebook.sh --kafka --timeout "$DEMO_SECONDS" notebooks/B_producer.ipynb \
    > logs/B_producer.log 2>&1 &
NB_PIDS+=("$!")

nohup bash run_notebook.sh --timeout "$DEMO_SECONDS" notebooks/B_monitor.ipynb \
    > logs/B_monitor.log 2>&1 &
NB_PIDS+=("$!")

echo
echo "=== 6/6 starting dashboard ==="
nohup python dashboard.py > logs/dashboard.log 2>&1 &
DASH_PID="$!"
sleep 2

echo
echo ">>> dashboard: http://127.0.0.1:7070 <<<"
echo
echo "Running for ~${DEMO_SECONDS}s. Logs in logs/, executed notebooks will land in runs/."
echo "Press Ctrl-C to stop everything early."
echo

wait "${NB_PIDS[@]}"

echo
echo "=== demo run finished ==="
echo "Executed notebooks: runs/"
echo "Logs:                logs/"
echo "Dashboard is still running at http://127.0.0.1:7070"
echo "Stop it with: kill $DASH_PID"
