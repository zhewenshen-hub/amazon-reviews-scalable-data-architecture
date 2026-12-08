import argparse
import time

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark import StorageLevel

# ==================================================
# Configuration
# ==================================================

parser = argparse.ArgumentParser()

parser.add_argument("--base", required=True)
parser.add_argument("--start-month", default="2022-01")
parser.add_argument("--end-month", default="2023-08")

# Initial rules used as reference points,
# not empirically optimal thresholds.

parser.add_argument("--monthly-min", type=int, default=20)
parser.add_argument("--rate-threshold", type=float, default=0.20)
parser.add_argument("--min-streak", type=int, default=3)

args = parser.parse_args()

BASE = args.base.rstrip("/")
PROCESSED = f"{BASE}/processed"
RESULTS = f"{BASE}/results"

spark = (
    SparkSession.builder
    .appName("AmazonReviewsThresholdEDA")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.adaptive.enabled", "true")
    .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
    .config("spark.sql.shuffle.partitions", "128")
    .getOrCreate()
)

start = time.time()

KEYS = ["category", "parent_asin"]

MONTHLY_MIN = args.monthly_min
RATE_THRESHOLD = args.rate_threshold
MIN_STREAK = args.min_streak

VOLUME_CUTOFFS = [5, 10, 20, 30, 50, 100]
RATE_CUTOFFS = [0.10, 0.15, 0.20, 0.25, 0.30, 0.40]
TOTAL_CUTOFFS = [50, 60, 100, 150, 200, 500]


def log(message):
    elapsed = (time.time() - start) / 60
    print(f"[{elapsed:.2f} min] {message}", flush=True)


def save(df, name):

    path = f"{RESULTS}/{name}"

    log(f"Writing {name}")

    df.write.mode("overwrite").parquet(path)

    log(f"Completed {name}")

    return spark.read.parquet(path)


def percentile(column, probabilities):

    return F.percentile_approx(
        column,
        F.array(*[F.lit(p) for p in probabilities]),
        2000
    )


# ==================================================
# Load existing product-month aggregation
# ==================================================

log("Loading product-month aggregation")

all_months = (
    spark.read.parquet(f"{PROCESSED}/agg_product_month")
    .select(
        "category",
        "parent_asin",
        "review_month",
        "review_count",
        "low_rating_count"
    )
    .filter(F.col("review_count") > 0)
    .withColumn(
        "review_month",
        F.substring(F.col("review_month").cast("string"), 1, 7)
    )
    .withColumn(
        "low_rating_rate",
        F.col("low_rating_count") / F.col("review_count")
    )
)

# ==================================================
# Stage 1: Monthly coverage
# Question: Which analysis period is appropriate?
# ==================================================

log("Stage 1: Monthly data coverage")

coverage = (
    all_months.groupBy("category", "review_month")
    .agg(
        F.sum("review_count").alias("review_count"),

        F.sum("low_rating_count").alias("low_rating_count"),

        # One row per category/product/month.
        F.count("*").alias("active_products"),

        F.avg("review_count").alias("mean_reviews_per_product"),

        F.percentile_approx(
            "review_count", 0.5, 2000
        ).alias("median_reviews_per_product")
    )
    .withColumn(
        "category_low_rating_rate",
        F.col("low_rating_count") / F.col("review_count")
    )
)

coverage_window = (
    Window.partitionBy("category")
    .orderBy("review_month")
)

coverage = (
    coverage
    .withColumn(
        "previous_month",
        F.lag("review_month").over(coverage_window)
    )
    .withColumn(
        "previous_review_count",
        F.lag("review_count").over(coverage_window)
    )
    .withColumn(
        "previous_active_products",
        F.lag("active_products").over(coverage_window)
    )
    .withColumn(
        "adjacent_month",
        F.add_months(
            F.to_date(
                F.concat(F.col("previous_month"), F.lit("-01"))
            ),
            1
        ) == F.to_date(
            F.concat(F.col("review_month"), F.lit("-01"))
        )
    )
    .withColumn(
        "review_volume_mom",
        F.when(
            F.col("adjacent_month"),
            F.col("review_count") /
            F.col("previous_review_count") - 1
        )
    )
    .withColumn(
        "active_products_mom",
        F.when(
            F.col("adjacent_month"),
            F.col("active_products") /
            F.col("previous_active_products") - 1
        )
    )
    .drop(
        "previous_month",
        "previous_review_count",
        "previous_active_products",
        "adjacent_month"
    )
)

coverage = save(
    coverage,
    "eda_monthly_coverage"
)

# ==================================================
# Restrict to proposed analysis period
# ==================================================

log("Preparing analysis-period data")

monthly = (
    all_months
    .filter(
        (F.col("review_month") >= args.start_month)
        & (F.col("review_month") <= args.end_month)
    )
    .withColumn(
        "month_index",
        F.year(
            F.to_date(
                F.concat(F.col("review_month"), F.lit("-01"))
            )
        ) * 12
        + F.month(
            F.to_date(
                F.concat(F.col("review_month"), F.lit("-01"))
            )
        )
    )
    .persist(StorageLevel.DISK_ONLY)
)

# ==================================================
# Stage 2: Review-volume stability
# Question: How many reviews are needed per month?
# ==================================================

log("Stage 2: Monthly volume and rate stability")

volume_binned = (
    monthly
    .withColumn(
        "volume_bin",
        F.when(F.col("review_count") < 5, "1-4")
        .when(F.col("review_count") < 10, "5-9")
        .when(F.col("review_count") < 20, "10-19")
        .when(F.col("review_count") < 30, "20-29")
        .when(F.col("review_count") < 50, "30-49")
        .when(F.col("review_count") < 100, "50-99")
        .otherwise("100+")
    )
    .withColumn(
        "bin_order",
        F.when(F.col("review_count") < 5, 1)
        .when(F.col("review_count") < 10, 2)
        .when(F.col("review_count") < 20, 3)
        .when(F.col("review_count") < 30, 4)
        .when(F.col("review_count") < 50, 5)
        .when(F.col("review_count") < 100, 6)
        .otherwise(7)
    )
)

# Wilson 95% interval width:
# quantifies approximate binomial sampling uncertainty.
# It does not account for selection bias or dependence.

z = 1.96

n = F.col("review_count").cast("double")
p = F.col("low_rating_rate")

wilson_width = (
    2 * z
    * F.sqrt(
        p * (1 - p) / n
        + z * z / (4 * n * n)
    )
    / (1 + z * z / n)
)

volume_binned = volume_binned.withColumn(
    "wilson_width",
    wilson_width
)

stability = (
    volume_binned
    .groupBy("category", "volume_bin", "bin_order")
    .agg(
        F.count("*").alias("product_month_count"),

        F.sum("review_count").alias("review_count"),

        F.avg("low_rating_rate").alias("mean_rate"),

        F.stddev_pop("low_rating_rate").alias("rate_stddev"),

        F.avg(
            F.when(
                (F.col("low_rating_rate") == 0)
                | (F.col("low_rating_rate") == 1),
                1.0
            ).otherwise(0.0)
        ).alias("extreme_rate_share"),

        F.avg("wilson_width").alias("mean_wilson_width"),

        F.percentile_approx(
            "wilson_width", 0.5, 2000
        ).alias("median_wilson_width"),

        percentile(
            "low_rating_rate",
            [0.25, 0.5, 0.75, 0.9, 0.95]
        ).alias("quantiles")
    )
    .withColumn("q1", F.col("quantiles")[0])
    .withColumn("median", F.col("quantiles")[1])
    .withColumn("q3", F.col("quantiles")[2])
    .withColumn("p90", F.col("quantiles")[3])
    .withColumn("p95", F.col("quantiles")[4])
    .withColumn("iqr", F.col("q3") - F.col("q1"))
    .drop("quantiles")
)

stability = save(
    stability,
    "eda_volume_rate_stability"
)

# Retention under different volume thresholds.

retention_expressions = []

for cutoff in VOLUME_CUTOFFS:

    retention_expressions.append(
        F.sum(
            F.when(
                F.col("review_count") >= cutoff,
                1
            ).otherwise(0)
        ).alias(f"eligible_months_{cutoff}")
    )

    retention_expressions.append(
        F.sum(
            F.when(
                F.col("review_count") >= cutoff,
                F.col("review_count")
            ).otherwise(0)
        ).alias(f"covered_reviews_{cutoff}")
    )

volume_retention = (
    monthly.groupBy("category")
    .agg(
        F.count("*").alias("total_product_months"),
        F.sum("review_count").alias("total_reviews"),
        *retention_expressions
    )
)

for cutoff in VOLUME_CUTOFFS:

    volume_retention = (
        volume_retention
        .withColumn(
            f"month_retention_{cutoff}",
            F.col(f"eligible_months_{cutoff}")
            / F.col("total_product_months")
        )
        .withColumn(
            f"review_coverage_{cutoff}",
            F.col(f"covered_reviews_{cutoff}")
            / F.col("total_reviews")
        )
    )

volume_retention = save(
    volume_retention,
    "eda_monthly_volume_retention"
)

# ==================================================
# Stage 3: Conditional low-rating distributions
# Question: What should qualify as a high-rate month?
# ==================================================

log("Stage 3: Conditional low-rating distributions")

# Calculate distributions under several candidate
# minimum-review thresholds rather than assuming
# that 20 is already the final choice.

conditional = (
    monthly
    .filter(F.col("review_count") >= 5)
    .withColumn(
        "minimum_reviews",
        F.explode(
            F.array(*[
                F.lit(v) for v in VOLUME_CUTOFFS
            ])
        )
    )
    .filter(
        F.col("review_count") >= F.col("minimum_reviews")
    )
)

rate_expressions = [
    F.avg(
        F.when(
            F.col("low_rating_rate") >= cutoff,
            1.0
        ).otherwise(0.0)
    ).alias(f"share_ge_{int(round(cutoff * 100))}")
    for cutoff in RATE_CUTOFFS
]

rate_distribution = (
    conditional
    .groupBy("category", "minimum_reviews")
    .agg(
        F.count("*").alias("eligible_product_months"),

        F.avg("low_rating_rate").alias("mean_rate"),

        percentile(
            "low_rating_rate",
            [0.25, 0.5, 0.75, 0.9, 0.95, 0.99]
        ).alias("quantiles"),

        *rate_expressions
    )
    .withColumn("q1", F.col("quantiles")[0])
    .withColumn("median", F.col("quantiles")[1])
    .withColumn("p75", F.col("quantiles")[2])
    .withColumn("p90", F.col("quantiles")[3])
    .withColumn("p95", F.col("quantiles")[4])
    .withColumn("p99", F.col("quantiles")[5])
    .drop("quantiles")
)

rate_distribution = save(
    rate_distribution,
    "eda_conditional_rate_distribution"
)

# Exact histogram counts in 5-percentage-point bins.
# A separate endpoint bin represents exactly 100%.

rate_histogram = (
    conditional
    .withColumn(
        "rate_bin",
        F.floor(
            F.col("low_rating_rate") * 20
        ).cast("int")
    )
    .groupBy(
        "category",
        "minimum_reviews",
        "rate_bin"
    )
    .agg(
        F.count("*").alias("count")
    )
)

rate_histogram = save(
    rate_histogram,
    "eda_conditional_rate_histogram"
)

# ==================================================
# Stage 4: Category-relative low-rating rates
# Question: Is a universal threshold appropriate?
# ==================================================

log("Stage 4: Category-relative low-rating rates")

category_baseline = (
    coverage.select(
        "category",
        "review_month",
        F.col("review_count").alias("category_review_count"),
        F.col("low_rating_count").alias("category_low_rating_count")
    )
)

relative = (
    monthly
    .filter(F.col("review_count") >= MONTHLY_MIN)
    .join(
        F.broadcast(category_baseline),
        ["category", "review_month"],
        "inner"
    )
    # Leave the focal product out of its category
    # benchmark to avoid self-inclusion.
    .withColumn(
        "other_review_count",
        F.col("category_review_count")
        - F.col("review_count")
    )
    .withColumn(
        "other_low_rating_count",
        F.col("category_low_rating_count")
        - F.col("low_rating_count")
    )
    .filter(F.col("other_review_count") > 0)
    .withColumn(
        "category_baseline_rate",
        F.col("other_low_rating_count")
        / F.col("other_review_count")
    )
    .withColumn(
        "excess_rate",
        F.col("low_rating_rate")
        - F.col("category_baseline_rate")
    )
)

relative_distribution = (
    relative.groupBy("category")
    .agg(
        F.count("*").alias("eligible_product_months"),

        F.avg("category_baseline_rate").alias("mean_baseline"),

        F.avg("excess_rate").alias("mean_excess"),

        percentile(
            "excess_rate",
            [0.5, 0.75, 0.9, 0.95]
        ).alias("quantiles"),

        F.avg(
            F.when(
                F.col("low_rating_rate") >= RATE_THRESHOLD,
                1.0
            ).otherwise(0.0)
        ).alias("absolute_flag_share"),

        F.avg(
            F.when(
                F.col("excess_rate") >= 0.05,
                1.0
            ).otherwise(0.0)
        ).alias("relative_5pp_share"),

        F.avg(
            F.when(
                F.col("excess_rate") >= 0.10,
                1.0
            ).otherwise(0.0)
        ).alias("relative_10pp_share"),

        F.avg(
            F.when(
                (F.col("low_rating_rate") >= RATE_THRESHOLD)
                & (F.col("excess_rate") >= 0.05),
                1.0
            ).otherwise(0.0)
        ).alias("both_rules_share")
    )
    .withColumn("median_excess", F.col("quantiles")[0])
    .withColumn("p75_excess", F.col("quantiles")[1])
    .withColumn("p90_excess", F.col("quantiles")[2])
    .withColumn("p95_excess", F.col("quantiles")[3])
    .drop("quantiles")
    .withColumn("monthly_min", F.lit(MONTHLY_MIN))
    .withColumn("absolute_threshold", F.lit(RATE_THRESHOLD))
)

relative_distribution = save(
    relative_distribution,
    "eda_category_relative_rate"
)

# ==================================================
# Stage 5: Consecutive high-rate months
# Question: How long should persistence be?
# ==================================================

log("Stage 5: Persistence distribution")

# Use reference thresholds without applying
# minimum streak or total-review filters.

qualifying_months = (
    monthly.filter(
        (F.col("review_count") >= MONTHLY_MIN)
        & (F.col("low_rating_rate") >= RATE_THRESHOLD)
    )
)

streak_window = (
    Window.partitionBy(*KEYS)
    .orderBy("month_index")
)

# Gaps and islands:
# Missing months and nonqualifying months
# break consecutive sequences.

streaks = (
    qualifying_months
    .withColumn(
        "sequence_number",
        F.row_number().over(streak_window)
    )
    .withColumn(
        "streak_group",
        F.col("month_index")
        - F.col("sequence_number")
    )
    .groupBy(*KEYS, "streak_group")
    .agg(
        F.count("*").alias("streak_length")
    )
)

max_streak = (
    streaks.groupBy(*KEYS)
    .agg(
        F.max("streak_length").alias("max_streak")
    )
)

# Include every product observed during the period,
# including products with zero qualifying months.

product_totals = (
    monthly.groupBy(*KEYS)
    .agg(
        F.sum("review_count").alias("total_reviews"),
        F.sum("low_rating_count").alias("total_low_ratings"),
        F.count("*").alias("active_months")
    )
)

product_profile = (
    product_totals
    .join(max_streak, KEYS, "left")
    .fillna({"max_streak": 0})
    .persist(StorageLevel.DISK_ONLY)
)

streak_distribution = (
    product_profile
    .groupBy("category", "max_streak")
    .agg(
        F.count("*").alias("product_count")
    )
)

category_window = Window.partitionBy("category")

streak_distribution = (
    streak_distribution
    .withColumn(
        "total_products",
        F.sum("product_count").over(category_window)
    )
    .withColumn(
        "product_share",
        F.col("product_count") / F.col("total_products")
    )
    .withColumn("monthly_min", F.lit(MONTHLY_MIN))
    .withColumn("rate_threshold", F.lit(RATE_THRESHOLD))
)

streak_distribution = save(
    streak_distribution,
    "eda_streak_distribution"
)

# Survival distribution of maximum streak length.

survival_expressions = [
    F.sum(
        F.when(
            F.col("max_streak") >= k,
            F.col("product_count")
        ).otherwise(0)
    ).alias(f"products_ge_{k}")
    for k in range(1, 13)
]

streak_survival = (
    streak_distribution
    .groupBy("category")
    .agg(
        F.sum("product_count").alias("total_products"),
        *survival_expressions
    )
)

for k in range(1, 13):

    streak_survival = streak_survival.withColumn(
        f"share_ge_{k}",
        F.col(f"products_ge_{k}")
        / F.col("total_products")
    )

for k in range(1, 12):

    streak_survival = streak_survival.withColumn(
        f"extension_ratio_{k}_to_{k+1}",
        F.when(
            F.col(f"products_ge_{k}") > 0,
            F.col(f"products_ge_{k+1}")
            / F.col(f"products_ge_{k}")
        )
    )

streak_survival = save(
    streak_survival,
    "eda_streak_survival"
)

# ==================================================
# Stage 6: Total-review threshold
# Question: Is an additional total minimum necessary?
# ==================================================

log("Stage 6: Total review threshold retention")

# Do not apply a total-review minimum yet.

persistent_products = (
    product_profile
    .filter(F.col("max_streak") >= MIN_STREAK)
)

total_expressions = [
    F.sum(
        F.when(
            F.col("total_reviews") >= cutoff,
            1
        ).otherwise(0)
    ).alias(f"eligible_{cutoff}")
    for cutoff in TOTAL_CUTOFFS
]

total_retention = (
    persistent_products.groupBy("category")
    .agg(
        F.count("*").alias("persistent_product_count"),

        F.min("total_reviews").alias("minimum_total_reviews"),

        F.avg("total_reviews").alias("mean_total_reviews"),

        percentile(
            "total_reviews",
            [0.1, 0.25, 0.5, 0.75, 0.9, 0.95]
        ).alias("quantiles"),

        *total_expressions
    )
    .withColumn("p10", F.col("quantiles")[0])
    .withColumn("q1", F.col("quantiles")[1])
    .withColumn("median", F.col("quantiles")[2])
    .withColumn("q3", F.col("quantiles")[3])
    .withColumn("p90", F.col("quantiles")[4])
    .withColumn("p95", F.col("quantiles")[5])
    .drop("quantiles")
)

# Keep categories with no persistent products.

categories = coverage.select("category").distinct()

total_retention = (
    categories
    .join(total_retention, "category", "left")
    .fillna({
        "persistent_product_count": 0,
        **{
            f"eligible_{cutoff}": 0
            for cutoff in TOTAL_CUTOFFS
        }
    })
)

for cutoff in TOTAL_CUTOFFS:

    total_retention = total_retention.withColumn(
        f"retention_{cutoff}",
        F.when(
            F.col("persistent_product_count") > 0,
            F.col(f"eligible_{cutoff}")
            / F.col("persistent_product_count")
        )
    )

total_retention = (
    total_retention
    .withColumn("monthly_min", F.lit(MONTHLY_MIN))
    .withColumn("rate_threshold", F.lit(RATE_THRESHOLD))
    .withColumn("minimum_streak", F.lit(MIN_STREAK))
)

total_retention = save(
    total_retention,
    "eda_total_volume_retention"
)

# ==================================================
# Stage 7: Validation and configuration
# ==================================================

log("Stage 7: Validation")

invalid = (
    monthly.filter(
        F.col("low_rating_count").isNull()
        | (F.col("low_rating_count") < 0)
        | (F.col("low_rating_count") > F.col("review_count"))
    ).limit(1).count()
)

assert invalid == 0, "Invalid low-rating counts"

# Reconcile conditional histogram counts
# with eligible population counts.

histogram_totals = (
    rate_histogram
    .groupBy("category", "minimum_reviews")
    .agg(
        F.sum("count").alias("histogram_count")
    )
)

histogram_validation = (
    rate_distribution.select(
        "category",
        "minimum_reviews",
        "eligible_product_months"
    )
    .join(
        histogram_totals,
        ["category", "minimum_reviews"],
        "full"
    )
    .withColumn(
        "difference",
        F.coalesce(F.col("histogram_count"), F.lit(0))
        - F.coalesce(
            F.col("eligible_product_months"),
            F.lit(0)
        )
    )
)

histogram_validation = save(
    histogram_validation,
    "eda_threshold_validation"
)

assert (
    histogram_validation
    .filter(F.col("difference") != 0)
    .count() == 0
), "Histogram population mismatch"

# Verify that persistent products have at least
# monthly_min * minimum_streak total reviews.

assert (
    persistent_products
    .filter(
        F.col("total_reviews")
        < MONTHLY_MIN * MIN_STREAK
    )
    .limit(1)
    .count() == 0
), "Inconsistent persistence and review counts"

configuration = spark.createDataFrame(
    [(
        args.start_month,
        args.end_month,
        MONTHLY_MIN,
        RATE_THRESHOLD,
        MIN_STREAK
    )],
    [
        "start_month",
        "end_month",
        "reference_monthly_min",
        "reference_rate_threshold",
        "reference_minimum_streak"
    ]
)

save(configuration, "eda_threshold_config")

log("VALIDATION PASSED")

# ==================================================
# Display key results
# ==================================================

log("Monthly volume retention")
volume_retention.show(truncate=False)

log("Conditional low-rating distribution")
rate_distribution.orderBy(
    "category", "minimum_reviews"
).show(30, truncate=False)

log("Category-relative rate distribution")
relative_distribution.show(truncate=False)

log("Streak survival")
streak_survival.show(truncate=False)

log("Total volume retention")
total_retention.show(truncate=False)

product_profile.unpersist()
monthly.unpersist()

log("ALL THRESHOLD EDA STAGES COMPLETED")

spark.stop()
