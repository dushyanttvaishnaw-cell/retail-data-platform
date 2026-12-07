#!/usr/bin/env bash
# End-to-end run of the whole platform through the Airflow DAGs, from an empty warehouse.
# Used to produce the committed reports and dashboard data, and by CI.
#
#   1. reset everything, generate the simulated sources, publish drop 1
#   2. run the 5 DAGs in order (ingestion -> validation -> transformation -> warehouse load -> reporting)
#   3. publish drop 2 (June: new orders, late-arriving May orders, status changes, SCD2 changes)
#   4. failure + recovery demo: the sales API goes down, ingestion fails cleanly and alerts;
#      the API comes back flaky (30% HTTP 500s), the next run retries through the errors and recovers
#   5. run the 5 DAGs again (incremental)
#   6. run the test suite and save the results
set -euo pipefail
cd "$(dirname "$0")/.."
export PYTHONPATH="$PWD" AIRFLOW__CORE__DAGS_FOLDER="$PWD/airflow/dags" AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW_HOME="${AIRFLOW_HOME:-$PWD/.airflow}"
PY="${PYTHON:-python}"
API_PORT="${API_PORT:-5050}"
LOG_DIR=reports/runs; mkdir -p "$LOG_DIR"

start_api() { SALES_API_FAILURE_RATE="${1:-0}" nohup "$PY" -m sources.sales_api.app --port "$API_PORT" > "$LOG_DIR/sales_api.log" 2>&1 &
              echo $! > /tmp/retail_api.pid; sleep 2; }
stop_api()  { [ -f /tmp/retail_api.pid ] && kill "$(cat /tmp/retail_api.pid)" 2>/dev/null || true; sleep 1; }
run_dag()   { echo "== airflow dags test $1"; airflow dags test "$1" "$(date -u +%Y-%m-%dT%H:%M:%S)" > "$LOG_DIR/$1_$2.log" 2>&1 \
              && grep -E "DagRun Finished" "$LOG_DIR/$1_$2.log" | sed -E 's/.*(dag_id=[a-z_]+).*(state=[a-z]+).*/   \1 \2/'; }
all_dags()  { for d in retail_ingestion retail_validation retail_transformation retail_warehouse_load retail_reporting_refresh; do run_dag "$d" "$1"; done; }

airflow db migrate > /dev/null
stop_api
"$PY" -m scripts.reset_environment
"$PY" -m sources.generator.generate > /dev/null
"$PY" -m sources.publish --drop 1
start_api 0
all_dags drop1

"$PY" -m sources.publish --drop 2
echo "== recovery demo: sales API down"
stop_api
"$PY" -m ingestion.run --sources sales_api > "$LOG_DIR/outage_run.log" 2>&1 && { echo "expected a failure"; exit 1; } || echo "   ingestion failed as expected (source down), alert recorded"
echo "== recovery demo: API back but flaky (30% HTTP 500), small pages so the retries are exercised"
start_api 0.3
SALES_API_PAGE_SIZE=200 all_dags drop2
stop_api

"$PY" -m quality_checks.profiling > /dev/null
echo "== tests"
mkdir -p reports/tests
"$PY" -m pytest -q --junitxml=reports/tests/junit.xml | tee reports/tests/pytest_output.txt | tail -3
echo "done"
