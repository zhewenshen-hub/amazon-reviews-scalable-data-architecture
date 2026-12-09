-- Analytical SQL Reference
--
-- This file documents representative SQL logic
-- implemented and executed in the PySpark pipeline.
--
-- Executable implementations:
--   spark/04_join_aggregate.py
--   spark/03c_threshold_eda.py
--   spark/05_complex_queries.py
--
-- This reference file is not a standalone
-- execution entry point.

-- Q1: Product-month aggregation

SELECT
    category,
    parent_asin,
    review_month,
    COUNT(*) AS review_count,
    SUM(CASE WHEN rating <= 2 THEN 1 ELSE 0 END)
        AS low_rating_count,
    AVG(rating) AS avg_rating,
    AVG(CASE WHEN rating <= 2 THEN 1.0 ELSE 0.0 END)
        AS low_rating_rate
FROM fact_review
GROUP BY category, parent_asin, review_month;

-- Q2: Metadata enrichment

SELECT
    a.*,
    p.product_title,
    p.price_numeric,
    p.store
FROM agg_product_month a
LEFT JOIN dim_product p
    ON a.category = p.category
    AND a.parent_asin = p.parent_asin;

-- Q3: Category-month trends

SELECT
    category,
    review_month,
    SUM(review_count) AS review_count,
    SUM(low_rating_count) AS low_rating_count,
    SUM(low_rating_count) * 1.0
        / SUM(review_count) AS low_rating_rate
FROM agg_product_month
GROUP BY category, review_month
ORDER BY category, review_month;

-- Q4: Persistent risk detection using gaps and islands

WITH period_data AS (
    SELECT *
    FROM agg_product_month
    WHERE review_month BETWEEN '2022-01' AND '2023-08'
),
eligible AS (
    SELECT *,
        CAST(SUBSTRING(review_month, 1, 4) AS INT) * 12
        + CAST(SUBSTRING(review_month, 6, 2) AS INT)
            AS month_index
    FROM period_data
    WHERE review_count >= 20
      AND low_rating_rate >= 0.20
),
numbered AS (
    SELECT *,
        month_index - ROW_NUMBER() OVER (
            PARTITION BY category, parent_asin
            ORDER BY month_index
        ) AS streak_group
    FROM eligible
),
streaks AS (
    SELECT
        category,
        parent_asin,
        streak_group,
        COUNT(*) AS streak_length
    FROM numbered
    GROUP BY category, parent_asin, streak_group
),
persistent AS (
    SELECT
        category,
        parent_asin,
        MAX(streak_length) AS max_streak
    FROM streaks
    GROUP BY category, parent_asin
    HAVING MAX(streak_length) >= 3
),
totals AS (
    SELECT
        category,
        parent_asin,
        SUM(review_count) AS total_reviews,
        SUM(low_rating_count) AS total_low_ratings,
        SUM(low_rating_count) * 1.0
            / SUM(review_count) AS low_rating_rate
    FROM period_data
    GROUP BY category, parent_asin
    HAVING SUM(review_count) >= 100
)
SELECT
    p.category,
    p.parent_asin,
    p.max_streak,
    t.total_reviews,
    t.total_low_ratings,
    t.low_rating_rate
FROM persistent p
JOIN totals t
    ON p.category = t.category
    AND p.parent_asin = t.parent_asin;

-- Q5: AI complaint distribution

SELECT
    f.category,
    b.issue_type,
    COUNT(*) AS classified_reviews
FROM bridge_review_issue b
JOIN fact_review f
    ON b.review_key = f.review_key
GROUP BY f.category, b.issue_type;
