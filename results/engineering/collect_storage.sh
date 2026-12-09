#!/usr/bin/env bash

: "${BUCKET:?Please set BUCKET first}"
BASE="gs://${BUCKET}/amazon-reviews"

OUTPUT="results/engineering/storage_summary.tsv"

printf "layer\tdataset\tbytes\n" > "$OUTPUT"

collect_size() {
    local layer="$1"
    local dataset="$2"
    local path="$3"
    local result
    local bytes

    echo "Collecting: $dataset"

    if result=$(gcloud storage du --summarize "$path"); then
        bytes=$(echo "$result" | awk 'NR==1 {print $1}')

        if [[ "$bytes" =~ ^[0-9]+$ ]]; then
            printf "%s\t%s\t%s\n" \
                "$layer" "$dataset" "$bytes" >> "$OUTPUT"
            echo "Completed: $dataset ($bytes bytes)"
        else
            echo "Unexpected output: $dataset"
        fi
    else
        echo "Failed: $dataset"
    fi
}

collect_size Bronze raw "$BASE/raw/"
collect_size Bronze staged_reviews "$BASE/processed/staged_reviews/"
collect_size Bronze staged_metadata "$BASE/processed/staged_metadata/"

collect_size Silver fact_review "$BASE/processed/fact_review/"
collect_size Silver dim_product "$BASE/processed/dim_product/"

collect_size Gold agg_product_month "$BASE/processed/agg_product_month/"
collect_size Gold enriched_product_month "$BASE/processed/enriched_product_month/"
collect_size Gold bridge_review_issue "$BASE/processed/bridge_review_issue/"
collect_size Gold exports "$BASE/exports/"

echo "STORAGE COLLECTION COMPLETED"
