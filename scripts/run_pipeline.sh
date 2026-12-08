#!/usr/bin/env bash

set -euo pipefail

cd "$(dirname "$0")/.."

: "${PROJECT_ID:?Set PROJECT_ID first}"
: "${BUCKET:?Set BUCKET first}"

REGION="${REGION:-us-central1}"
CLUSTER="${CLUSTER:-amazon-reviews-spark}"
BASE="gs://${BUCKET}/amazon-reviews"

run_job() {
    local script="$1"
    shift

    echo ""
    echo "========================================"
    echo "Running: ${script}"
    echo "========================================"

    gcloud dataproc jobs submit pyspark "$script" \
        --project="$PROJECT_ID" \
        --cluster="$CLUSTER" \
        --region="$REGION" \
        -- "$@"
}

run_job spark/00_test_spark.py

run_job spark/01_ingest.py --base "$BASE"

run_job spark/02_clean.py --base "$BASE"

run_job spark/03_eda.py --base "$BASE"

run_job spark/03b_distribution_profile.py --base "$BASE"

run_job spark/04_join_aggregate.py --base "$BASE"

run_job spark/03c_threshold_eda.py --base "$BASE"

run_job spark/05_complex_queries.py \
    --base "$BASE" \
    --start-month 2022-01 \
    --end-month 2023-08 \
    --monthly-min 20 \
    --rate-threshold 0.20 \
    --min-streak 3 \
    --total-min 100

run_job spark/06_export.py \
    --base "$BASE" \
    --top-products 100 \
    --evidence-per-product 20 \
    --ai-per-stratum 50

echo "Spark pipeline completed successfully."
