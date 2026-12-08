import argparse
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark import StorageLevel

parser = argparse.ArgumentParser()
parser.add_argument("--base", required=True)
args = parser.parse_args()

BASE = args.base.rstrip("/")
PROCESSED = f"{BASE}/processed"
RESULTS = f"{BASE}/results"

spark = (
    SparkSession.builder
    .appName("AmazonReviewsDistributionProfile")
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


def save(df, name):
    path = f"{RESULTS}/{name}"
    log(f"Writing {name}")

    df.write.mode("overwrite").parquet(path)

    log(f"Completed {name}")

    return spark.read.parquet(path)


# --------------------------------------------------
# Distribution profiling function
# --------------------------------------------------

def profile_distribution(source, column, name):

    log(f"Profiling {name}")

    data = (
        source.select(
            "category",
            F.col(column).cast("double").alias("value")
        )
        .filter(
            F.col("value").isNotNull()
            & ~F.isnan("value")
            & (F.abs(F.col("value")) < float("inf"))
        )
    )

    # Compress repeated values before subsequent
    # histogram and outlier calculations.
    frequency = (
        data.groupBy("category", "value")
        .agg(F.count("*").alias("frequency"))
        .persist(StorageLevel.DISK_ONLY)
    )

    # Approximate quartiles on original observations.
    # Lower accuracy reduces percentile merge overhead.
    quantiles = (
        data.groupBy("category")
        .agg(
            F.count("*").alias("n"),
            F.avg("value").alias("mean"),
            F.min("value").alias("minimum"),
            F.max("value").alias("maximum"),
            F.percentile_approx(
                "value",
                F.array(
                    F.lit(0.25),
                    F.lit(0.50),
                    F.lit(0.75),
                    F.lit(0.95),
                    F.lit(0.99)
                ),
                1000
            ).alias("quantiles")
        )
        .select(
            "category",
            "n",
            "mean",
            "minimum",
            "maximum",
            F.col("quantiles")[0].alias("q1"),
            F.col("quantiles")[1].alias("median"),
            F.col("quantiles")[2].alias("q3"),
            F.col("quantiles")[3].alias("p95"),
            F.col("quantiles")[4].alias("p99")
        )
        .withColumn("iqr", F.col("q3") - F.col("q1"))
        .withColumn(
            "lower_fence",
            F.col("q1") - 1.5 * F.col("iqr")
        )
        .withColumn(
            "upper_fence",
            F.col("q3") + 1.5 * F.col("iqr")
        )
    )

    quantiles = save(
        quantiles,
        f"dist_{name}_quantiles"
    )

    # --------------------------------------------------
    # Actual Tukey whiskers and outlier counts
    # --------------------------------------------------

    joined = frequency.join(
        F.broadcast(
            quantiles.select(
                "category",
                "lower_fence",
                "upper_fence"
            )
        ),
        on="category",
        how="inner"
    )

    inside = (
        (F.col("value") >= F.col("lower_fence"))
        & (F.col("value") <= F.col("upper_fence"))
    )

    whiskers = (
        joined.groupBy("category")
        .agg(
            F.min(
                F.when(inside, F.col("value"))
            ).alias("whisker_low"),

            F.max(
                F.when(inside, F.col("value"))
            ).alias("whisker_high"),

            F.sum(
                F.when(
                    F.col("value") < F.col("lower_fence"),
                    F.col("frequency")
                ).otherwise(0)
            ).alias("lower_outliers"),

            F.sum(
                F.when(
                    F.col("value") > F.col("upper_fence"),
                    F.col("frequency")
                ).otherwise(0)
            ).alias("upper_outliers")
        )
    )

    box_stats = (
        quantiles.join(whiskers, "category")
        .withColumn(
            "outlier_count",
            F.col("lower_outliers")
            + F.col("upper_outliers")
        )
        .withColumn(
            "outlier_rate",
            F.col("outlier_count") / F.col("n")
        )
    )

    box_stats = save(
        box_stats,
        f"dist_{name}_boxplot"
    )

    # --------------------------------------------------
    # Full-population histogram
    # Bin width = 0.1 in log10(1 + value) space
    # --------------------------------------------------

    histogram = (
        frequency
        .filter(F.col("value") >= 0)
        .withColumn(
            "bin_id",
            F.floor(
                F.log10(F.col("value") + 1) * 10
            ).cast("int")
        )
        .groupBy("category", "bin_id")
        .agg(
            F.sum("frequency").alias("count")
        )
        .withColumn(
            "bin_left",
            F.col("bin_id") / 10.0
        )
        .withColumn(
            "bin_right",
            (F.col("bin_id") + 1) / 10.0
        )
    )

    histogram = save(
        histogram,
        f"dist_{name}_histogram"
    )

    # --------------------------------------------------
    # Validate histogram population counts
    # --------------------------------------------------

    population = (
        frequency.groupBy("category")
        .agg(
            F.sum("frequency").alias("total_count"),

            F.sum(
                F.when(
                    F.col("value") < 0,
                    F.col("frequency")
                ).otherwise(0)
            ).alias("negative_count"),

            F.sum(
                F.when(
                    F.col("value") == 0,
                    F.col("frequency")
                ).otherwise(0)
            ).alias("zero_count")
        )
    )

    histogram_counts = (
        histogram.groupBy("category")
        .agg(
            F.sum("count").alias("histogram_count")
        )
    )

    validation = (
        population.join(
            histogram_counts,
            "category",
            "left"
        )
        .fillna({"histogram_count": 0})
        .withColumn(
            "difference",
            F.col("total_count")
            - F.col("negative_count")
            - F.col("histogram_count")
        )
    )

    validation = save(
        validation,
        f"dist_{name}_validation"
    )

    checks = validation.collect()

    assert len(checks) == 3, (
        f"Missing category in {name}"
    )

    assert all(
        r["difference"] == 0 for r in checks
    ), f"Histogram reconciliation failed: {name}"

    box_stats.show(truncate=False)

    frequency.unpersist()

    log(f"Finished profiling {name}")


# --------------------------------------------------
# Stage 1: Reviews per product
# Reuse existing EDA intermediate table
# --------------------------------------------------

log("Stage 1: Product review volume distribution")

product_volume = spark.read.parquet(
    f"{RESULTS}/product_review_volume"
)

profile_distribution(
    product_volume,
    "review_count",
    "product_volume"
)


# --------------------------------------------------
# Stage 2: Review text length
# --------------------------------------------------

log("Stage 2: Review text length distribution")

reviews = (
    spark.read.parquet(f"{PROCESSED}/fact_review")
    .select("category", "text_length")
)

profile_distribution(
    reviews,
    "text_length",
    "text_length"
)


# --------------------------------------------------
# Stage 3: Product price
# --------------------------------------------------

log("Stage 3: Product price distribution")

products = (
    spark.read.parquet(f"{PROCESSED}/dim_product")
    .select("category", "price_numeric")
)

profile_distribution(
    products,
    "price_numeric",
    "price"
)


# --------------------------------------------------
# Stage 4: Product-month review volume
# Supports monthly minimum-review threshold
# --------------------------------------------------

log("Stage 4: Product-month review volume distribution")

product_month = (
    spark.read.parquet(
        f"{PROCESSED}/agg_product_month"
    )
    .filter(
        (F.col("review_month") >= "2022-01")
        & (F.col("review_month") < "2023-09")
    )
    .select("category", "review_count")
)

monthly_thresholds = (
    product_month.groupBy("category")
    .agg(
        F.count("*").alias("product_month_count"),

        F.sum(
            F.when(
                F.col("review_count") >= 5, 1
            ).otherwise(0)
        ).alias("eligible_5"),

        F.sum(
            F.when(
                F.col("review_count") >= 10, 1
            ).otherwise(0)
        ).alias("eligible_10"),

        F.sum(
            F.when(
                F.col("review_count") >= 20, 1
            ).otherwise(0)
        ).alias("eligible_20"),

        F.sum(
            F.when(
                F.col("review_count") >= 50, 1
            ).otherwise(0)
        ).alias("eligible_50"),

        F.sum(
            F.when(
                F.col("review_count") >= 100, 1
            ).otherwise(0)
        ).alias("eligible_100")
    )
)

save(
    monthly_thresholds,
    "dist_monthly_thresholds"
).show(truncate=False)

log("ALL DISTRIBUTION PROFILES COMPLETED")

spark.stop()
