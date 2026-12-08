#!/usr/bin/env bash

set -euo pipefail

: "${PROJECT_ID:?Set PROJECT_ID first}"

REGION="${REGION:-us-central1}"
CLUSTER="${CLUSTER:-amazon-reviews-spark}"

gcloud dataproc clusters create "$CLUSTER" \
    --project="$PROJECT_ID" \
    --region="$REGION" \
    --master-machine-type=n2-standard-4 \
    --master-boot-disk-size=100GB \
    --num-workers=2 \
    --worker-machine-type=n2-standard-4 \
    --worker-boot-disk-size=200GB \
    --image-version=2.2-debian12 \
    --enable-component-gateway \
    --max-idle=30m
