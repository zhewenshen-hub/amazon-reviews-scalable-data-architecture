-- Logical analytical schemas.
-- Physical storage: GCS Parquet.
-- Selected analytical fields are shown below.
-- Logical keys are not enforced by Parquet.

-- Grain: one cleaned review
-- Logical key: review_key

CREATE TABLE fact_review (
    review_key STRING,
    category STRING,
    parent_asin STRING,
    asin STRING,
    rating DOUBLE,
    title STRING,
    text STRING,
    review_month STRING,
    is_low_rating INT,
    text_length INT
) USING PARQUET;

-- Grain: one product within one category
-- Logical key: category, parent_asin

CREATE TABLE dim_product (
    category STRING,
    parent_asin STRING,
    product_title STRING,
    price_numeric DOUBLE,
    store STRING
) USING PARQUET;

-- Grain: one product-category-month
-- Logical key: category, parent_asin, review_month

CREATE TABLE agg_product_month (
    category STRING,
    parent_asin STRING,
    review_month STRING,
    review_count BIGINT,
    low_rating_count BIGINT,
    avg_rating DOUBLE,
    low_rating_rate DOUBLE
) USING PARQUET;

-- Grain: one review-model-issue combination
-- Logical key: review_key, model_version, issue_type

CREATE TABLE bridge_review_issue (
    review_key STRING,
    model_version STRING,
    issue_type STRING
) USING PARQUET;
