import argparse
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# --------------------------------------------------
# Configuration
# --------------------------------------------------

parser = argparse.ArgumentParser()
parser.add_argument("--base", required=True)
args = parser.parse_args()

BASE = args.base.rstrip("/")
PROCESSED = f"{BASE}/processed"
RESULTS = f"{BASE}/results"

spark = (
    SparkSession.builder
    .appName("AmazonReviewsJoinOptimized")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.adaptive.enabled", "true")
    .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
    .config("spark.sql.shuffle.partitions", "128")
    .getOrCreate()
)

start = time.time()


def log(message):
    elapsed = (time.time() - start) / 60
    print(f"[{elapsed:.2f} min] {message}", flush=True)


def save(df, path, partition=False):
    log(f"Writing {path}")

    writer = df.write.mode("overwrite")

    if partition:
        writer = writer.partitionBy("category")

    writer.parquet(path)

    log(f"Completed {path}")

    return spark.read.parquet(path)


# --------------------------------------------------
# Load cleaned datasets
# --------------------------------------------------

log("Loading cleaned review and product datasets")

reviews = (
    spark.read.parquet(f"{PROCESSED}/fact_review")
    .select(
        "category",
        "parent_asin",
        "review_month",
        "rating",
        "is_low_rating"
    )
)

products = (
    spark.read.parquet(f"{PROCESSED}/dim_product")
    .select(
        "category",
        "parent_asin",
        "product_title",
        "price_numeric",
        "store"
    )
)

reviews.createOrReplaceTempView("fact_review")


# --------------------------------------------------
# Stage 1: Product-month aggregation
# --------------------------------------------------

log("Stage 1: Product-month aggregation")

product_month = spark.sql("""
    SELECT
        category,
        parent_asin,
        review_month,
        COUNT(*) AS review_count,
        SUM(is_low_rating) AS low_rating_count,
        AVG(rating) AS avg_rating,
        AVG(is_low_rating) AS low_rating_rate
    FROM fact_review
    GROUP BY
        category,
        parent_asin,
        review_month
""")

product_month = save(
    product_month,
    f"{PROCESSED}/agg_product_month",
    partition=True
)


# --------------------------------------------------
# Stage 2: Join aggregated reviews with metadata
# --------------------------------------------------

log("Stage 2: Joining product-month data with metadata")

products = products.withColumn(
    "metadata_matched",
    F.lit(1)
)

enriched = (
    product_month
    .join(
        products,
        on=["category", "parent_asin"],
        how="left"
    )
    .fillna({"metadata_matched": 0})
)

enriched = save(
    enriched,
    f"{PROCESSED}/enriched_product_month",
    partition=True
)


# --------------------------------------------------
# Stage 3: Metadata join coverage
# --------------------------------------------------

log("Stage 3: Computing metadata join coverage")

coverage = (
    enriched.groupBy("category")
    .agg(
        F.sum("review_count").alias("total_reviews"),

        F.sum(
            F.when(
                F.col("metadata_matched") == 1,
                F.col("review_count")
            ).otherwise(0)
        ).alias("matched_reviews"),

        F.sum(
            F.when(
                F.col("metadata_matched") == 0,
                F.col("review_count")
            ).otherwise(0)
        ).alias("unmatched_reviews"),

        F.count("*").alias("product_month_rows")
    )
    .withColumn(
        "match_rate",
        F.col("matched_reviews") / F.col("total_reviews")
    )
)

coverage = save(
    coverage,
    f"{RESULTS}/join_coverage"
)


# --------------------------------------------------
# Stage 4: Reconcile review counts
# --------------------------------------------------

log("Stage 4: Validating aggregation and join")

source_counts = (
    spark.read.parquet(f"{RESULTS}/category_overview")
    .select(
        "category",
        F.col("review_count").alias("source_review_count")
    )
)

aggregated_counts = coverage.select(
    "category",
    F.col("total_reviews").alias("aggregated_review_count")
)

validation = (
    source_counts
    .join(
        aggregated_counts,
        on="category",
        how="full"
    )
    .withColumn(
        "difference",
        F.coalesce(F.col("aggregated_review_count"), F.lit(0))
        - F.coalesce(F.col("source_review_count"), F.lit(0))
    )
)

validation = save(
    validation,
    f"{RESULTS}/join_validation"
)


# --------------------------------------------------
# Display and validate results
# --------------------------------------------------

log("Metadata join coverage")

coverage.orderBy("category").show(
    truncate=False
)

log("Review count reconciliation")

validation.orderBy("category").show(
    truncate=False
)

rows = validation.collect()

assert len(rows) == 3, (
    "Validation failed: expected three categories"
)

assert all(
    row["source_review_count"] is not None
    and row["aggregated_review_count"] is not None
    and row["difference"] == 0
    for row in rows
), "Validation failed: review counts do not reconcile"

log("VALIDATION PASSED")
log("ALL JOIN STAGES COMPLETED")

spark.stop()
