import argparse
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

parser = argparse.ArgumentParser()
parser.add_argument("--base", required=True)
args = parser.parse_args()

BASE = args.base
START = time.time()

spark = SparkSession.builder \
    .appName("AmazonReviewsEDAOptimized") \
    .config("spark.sql.adaptive.enabled", "true") \
    .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
    .config("spark.sql.shuffle.partitions", "128") \
    .config("spark.sql.session.timeZone", "UTC") \
    .getOrCreate()


def log(message):
    elapsed = (time.time() - START) / 60
    print(
        f"[{elapsed:.2f} min] {message}",
        flush=True
    )


def save(df, name, small=False):
    log(f"Writing {name}")

    if small:
        df = df.coalesce(1)

    df.write.mode("overwrite").parquet(
        f"{BASE}/results/{name}"
    )

    log(f"Completed {name}")


def load(name):
    return spark.read.parquet(
        f"{BASE}/results/{name}"
    )


log("Starting optimized full-data EDA")

# Read only required columns

reviews = spark.read.parquet(
    f"{BASE}/processed/fact_review"
).select(
    "category",
    "parent_asin",
    "rating",
    "review_month",
    "review_date",
    "is_low_rating",
    "text_length"
)

products = spark.read.parquet(
    f"{BASE}/processed/dim_product"
).select(
    "category",
    "product_title",
    "price_numeric",
    "store"
)


# ==========================================
# 1. Monthly rating aggregation
# ==========================================

log("Stage 1: Monthly rating aggregation")

monthly_rating = reviews.groupBy(
    "category",
    "review_month",
    "rating"
).agg(
    F.count("*").alias("review_count"),
    F.sum("is_low_rating").alias("low_rating_count"),
    F.count("is_low_rating").alias("valid_low_rating_count")
)

save(
    monthly_rating,
    "eda_monthly_rating_intermediate",
    small=True
)

monthly_rating = load(
    "eda_monthly_rating_intermediate"
)


# ==========================================
# 2. Rating distribution
# ==========================================

log("Stage 2: Rating distribution")

rating_dist = monthly_rating.groupBy(
    "category",
    "rating"
).agg(
    F.sum("review_count").alias("count")
)

save(
    rating_dist,
    "rating_distribution",
    small=True
)


# ==========================================
# 3. Monthly trends
# ==========================================

log("Stage 3: Monthly trends")

monthly = monthly_rating.groupBy(
    "category",
    "review_month"
).agg(
    F.sum("review_count").alias("review_count"),
    F.sum("low_rating_count").alias("low_rating_count"),
    F.sum("valid_low_rating_count").alias("_valid_count")
).withColumn(
    "low_rating_rate",
    F.col("low_rating_count") / F.col("_valid_count")
).drop("_valid_count")

save(
    monthly,
    "monthly_trends",
    small=True
)


# ==========================================
# 4. Text length and date profile
# ==========================================

log("Stage 4: Text length and date profile")

text_date_profile = reviews.groupBy(
    "category"
).agg(
    F.avg("text_length").alias("avg_length"),
    F.max("text_length").alias("max_length"),

    F.expr(
        "percentile_approx("
        "text_length, array(0.5, 0.95, 0.99), 10000)"
    ).alias("length_quantiles"),

    F.min("review_date").alias("first_review"),
    F.max("review_date").alias("last_review")
)

save(
    text_date_profile,
    "eda_text_date_intermediate",
    small=True
)

text_date_profile = load(
    "eda_text_date_intermediate"
)

text_profile = text_date_profile.select(
    "category",
    "avg_length",
    "max_length",

    F.col("length_quantiles")[0].alias("median_length"),
    F.col("length_quantiles")[1].alias("p95_length"),
    F.col("length_quantiles")[2].alias("p99_length")
)

save(
    text_profile,
    "text_length_profile",
    small=True
)


# ==========================================
# 5. Product review volume
# ==========================================

log("Stage 5: Product-level aggregation")

volume = reviews.groupBy(
    "category",
    "parent_asin"
).agg(
    F.count("*").alias("review_count"),
    F.sum("is_low_rating").alias("low_rating_count")
)

save(
    volume,
    "product_review_volume"
)

volume = load(
    "product_review_volume"
)


# ==========================================
# 6. Product volume profile
# ==========================================

log("Stage 6: Product volume profile")

volume_profile = volume.groupBy(
    "category"
).agg(
    F.count("*").alias("product_count"),
    F.avg("review_count").alias("mean_reviews"),
    F.max("review_count").alias("max_reviews"),

    F.expr(
        "percentile_approx("
        "review_count, "
        "array(0.25, 0.5, 0.75, 0.99), 10000)"
    ).alias("volume_quantiles")

).select(
    "category",
    "product_count",
    "mean_reviews",
    "max_reviews",

    F.col("volume_quantiles")[0].alias("q1"),
    F.col("volume_quantiles")[1].alias("median_reviews"),
    F.col("volume_quantiles")[2].alias("q3"),
    F.col("volume_quantiles")[3].alias("p99_reviews")
)

save(
    volume_profile,
    "product_volume_profile",
    small=True
)

volume_profile = load(
    "product_volume_profile"
)


# ==========================================
# 7. Category overview
# ==========================================

log("Stage 7: Category overview")

category_metrics = monthly_rating.groupBy(
    "category"
).agg(
    F.sum("review_count").alias("review_count"),

    F.sum(
        F.col("rating") * F.col("review_count")
    ).alias("_rating_sum"),

    F.sum(
        F.when(
            F.col("rating").isNotNull(),
            F.col("review_count")
        ).otherwise(0)
    ).alias("_rating_count"),

    F.sum("low_rating_count").alias("low_rating_count"),
    F.sum("valid_low_rating_count").alias("_valid_count")

).withColumn(
    "avg_rating",
    F.col("_rating_sum") / F.col("_rating_count")

).withColumn(
    "low_rating_rate",
    F.col("low_rating_count") / F.col("_valid_count")

).drop(
    "_rating_sum",
    "_rating_count",
    "_valid_count"
)

overview = category_metrics.join(
    volume_profile.select(
        "category",
        "product_count"
    ),
    "category"
).join(
    text_date_profile.select(
        "category",
        "first_review",
        "last_review"
    ),
    "category"
).select(
    "category",
    "review_count",
    "product_count",
    "avg_rating",
    "low_rating_count",
    "low_rating_rate",
    "first_review",
    "last_review"
)

save(
    overview,
    "category_overview",
    small=True
)


# ==========================================
# 8. High-volume outliers
# ==========================================

log("Stage 8: High-volume outliers")

thresholds = volume_profile.select(
    "category",
    "q1",
    "q3"
)

outliers = volume.join(
    F.broadcast(thresholds),
    "category"
).filter(
    F.col("review_count") >
    F.col("q3") +
    1.5 * (F.col("q3") - F.col("q1"))
)

w = Window.partitionBy(
    "category"
).orderBy(
    F.col("review_count").desc(),
    "parent_asin"
)

outliers = outliers.withColumn(
    "rank",
    F.row_number().over(w)
).filter(
    F.col("rank") <= 100
)

save(
    outliers,
    "volume_outliers",
    small=True
)


# ==========================================
# 9. Metadata quality
# ==========================================

log("Stage 9: Metadata quality")

metadata_profile = products.groupBy(
    "category"
).agg(
    F.count("*").alias("product_count"),

    F.sum(
        F.col("product_title").isNull().cast("long")
    ).alias("missing_title"),

    F.sum(
        F.col("price_numeric").isNull().cast("long")
    ).alias("missing_price"),

    F.sum(
        F.col("store").isNull().cast("long")
    ).alias("missing_store"),

    F.expr(
        "percentile_approx("
        "price_numeric, array(0.5, 0.99), 10000)"
    ).alias("price_quantiles"),

    F.max("price_numeric").alias("max_price")

).select(
    "category",
    "product_count",
    "missing_title",
    "missing_price",
    "missing_store",

    F.col("price_quantiles")[0].alias("median_price"),
    F.col("price_quantiles")[1].alias("p99_price"),

    "max_price"
)

save(
    metadata_profile,
    "metadata_profile",
    small=True
)


# ==========================================
# 10. Display saved results
# ==========================================

log("Displaying saved EDA results")

load("category_overview").show(truncate=False)
load("product_volume_profile").show(truncate=False)
load("metadata_profile").show(truncate=False)

log("ALL EDA STAGES COMPLETED")

spark.stop()
