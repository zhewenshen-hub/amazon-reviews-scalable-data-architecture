from pathlib import Path
import duckdb

Path("results").mkdir(exist_ok=True)

con = duckdb.connect()

# 1. Read review-level records
con.execute("""
CREATE OR REPLACE TABLE reviews AS
SELECT *
FROM read_json_auto(
    'exports/validation_reviews/part-*.json'
)
""")

# 2. Read Spark reference results
con.execute("""
CREATE OR REPLACE TABLE spark_expected AS
SELECT *
FROM read_csv_auto(
    'exports/validation_expected/part-*.csv',
    header=true,
    all_varchar=true
)
""")

# 3. Independently calculate metrics in DuckDB
con.execute("""
CREATE OR REPLACE TABLE duckdb_actual AS
SELECT
    category,
    parent_asin,
    CAST(review_month AS VARCHAR) AS review_month,
    COUNT(*) AS review_count,
    SUM(CASE WHEN rating <= 2
        THEN 1 ELSE 0 END) AS low_rating_count,
    AVG(CASE WHEN rating <= 2
        THEN 1.0 ELSE 0.0 END) AS low_rating_rate
FROM reviews
GROUP BY 1, 2, 3
""")

# 4. Full outer join detects missing keys
#    and differences in calculated metrics
con.execute("""
CREATE OR REPLACE TABLE comparison AS
SELECT
    COALESCE(s.category, d.category) AS category,
    COALESCE(s.parent_asin, d.parent_asin) AS parent_asin,
    COALESCE(s.review_month, d.review_month) AS review_month,

    CAST(s.review_count AS BIGINT) AS spark_review_count,
    d.review_count AS duckdb_review_count,

    CAST(s.low_rating_count AS BIGINT) AS spark_low_count,
    d.low_rating_count AS duckdb_low_count,

    CAST(s.low_rating_rate AS DOUBLE) AS spark_low_rate,
    d.low_rating_rate AS duckdb_low_rate,

    d.review_count -
        CAST(s.review_count AS BIGINT) AS count_difference,

    d.low_rating_count -
        CAST(s.low_rating_count AS BIGINT) AS low_count_difference,

    ABS(d.low_rating_rate -
        CAST(s.low_rating_rate AS DOUBLE)) AS rate_difference,

    CASE
        WHEN s.parent_asin IS NULL THEN 'MISSING_IN_SPARK'
        WHEN d.parent_asin IS NULL THEN 'MISSING_IN_DUCKDB'
        WHEN CAST(s.review_count AS BIGINT) = d.review_count
         AND CAST(s.low_rating_count AS BIGINT) = d.low_rating_count
         AND ABS(CAST(s.low_rating_rate AS DOUBLE)
             - d.low_rating_rate) <= 1e-8
        THEN 'PASS'
        ELSE 'FAIL'
    END AS validation_status

FROM spark_expected s
FULL OUTER JOIN duckdb_actual d
    ON s.category = d.category
    AND s.parent_asin = d.parent_asin
    AND s.review_month = d.review_month
""")

# 5. Summarize reconciliation
con.execute("""
CREATE OR REPLACE TABLE validation_summary AS
SELECT
    COUNT(*) AS compared_keys,
    COUNT(*) FILTER (
        WHERE validation_status = 'PASS'
    ) AS passed_keys,
    COUNT(*) FILTER (
        WHERE validation_status <> 'PASS'
    ) AS failed_keys,
    SUM(spark_review_count) AS spark_total_reviews,
    SUM(duckdb_review_count) AS duckdb_total_reviews,
    SUM(spark_low_count) AS spark_total_low_ratings,
    SUM(duckdb_low_count) AS duckdb_total_low_ratings,
    MAX(rate_difference) AS max_rate_difference
FROM comparison
""")

# 6. Save reproducible evidence
for table, filename in [
    ("duckdb_actual", "duckdb_actual.csv"),
    ("comparison", "duckdb_validation_detail.csv"),
    ("validation_summary", "duckdb_validation_summary.csv")
]:
    con.execute(f"""
        COPY (
            SELECT * FROM {table}
        )
        TO 'results/{filename}'
        (HEADER, DELIMITER ',')
    """)

# 7. Print results
print("\n=== REVIEW-LEVEL DATA QUALITY ===")

quality = con.execute("""
SELECT
    COUNT(*) AS total_rows,
    COUNT(DISTINCT review_key) AS distinct_review_keys,
    COUNT(*) FILTER (
        WHERE rating IS NULL OR rating NOT BETWEEN 1 AND 5
    ) AS invalid_ratings
FROM reviews
""").fetchone()

print("Total review rows:", quality[0])
print("Distinct review keys:", quality[1])
print("Invalid ratings:", quality[2])

print("\n=== PRODUCT-LEVEL COMPARISON ===")
print(con.execute("""
SELECT
    parent_asin,
    spark_review_count,
    duckdb_review_count,
    spark_low_count,
    duckdb_low_count,
    validation_status
FROM comparison
ORDER BY spark_review_count DESC
""").df().to_string(index=False))

print("\n=== VALIDATION SUMMARY ===")
print(con.execute("""
SELECT * FROM validation_summary
""").df().to_string(index=False))

compared, passed, failed = con.execute("""
SELECT compared_keys, passed_keys, failed_keys
FROM validation_summary
""").fetchone()

assert quality[0] > 0, "Empty validation dataset"
assert quality[0] == quality[1], "Duplicate review keys"
assert quality[2] == 0, "Invalid ratings detected"
assert compared > 0, "No product keys compared"
assert failed == 0, "Cross-engine mismatch detected"

print("\nVALIDATION PASSED")
print("Spark SQL and DuckDB SQL agree on all compared keys.")
print("Results saved to results/duckdb_*.csv")

con.close()
