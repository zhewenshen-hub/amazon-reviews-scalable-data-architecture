#!/usr/bin/env bash

set -euo pipefail

cd "$(dirname "$0")/.."

: "${BUCKET:?Set BUCKET first}"
: "${MONGODB_URI:?Set MONGODB_URI securely first}"

if [[ ! -f ai/claude_all_predictions.csv ]]; then
    echo "Missing Claude classification output."
    exit 1
fi

python ai/evaluate.py

python ai/analyze_predictions.py

python ai/create_bridge.py

gcloud storage cp \
    processed/bridge_review_issue.parquet \
    "gs://${BUCKET}/amazon-reviews/processed/bridge_review_issue/part-00000.parquet"

echo "AI postprocessing completed."
