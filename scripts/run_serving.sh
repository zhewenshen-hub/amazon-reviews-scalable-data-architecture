#!/usr/bin/env bash

set -euo pipefail

cd "$(dirname "$0")/.."

: "${BUCKET:?Set BUCKET first}"
: "${MONGODB_URI:?Set MONGODB_URI securely first}"

BASE="gs://${BUCKET}/amazon-reviews"

mkdir -p exports results

echo "Downloading serving datasets..."

gcloud storage cp --recursive \
    "${BASE}/exports/*" exports/

echo "Running independent DuckDB validation..."

python duckdb/validate.py

echo "Importing MongoDB collections..."

python mongodb/import_data.py

echo "Creating MongoDB indexes..."

python mongodb/create_indexes.py

echo "Running MongoDB validation..."

python mongodb/validate_mql.py

echo "Serving datasets and validation completed."

echo "Next: create the Atlas Search index using"
echo "mongodb/atlas_search_index.json"
echo "Then run: python mongodb/search_reviews.py"
