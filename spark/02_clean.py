import argparse
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

parser = argparse.ArgumentParser()
parser.add_argument("--base", required=True)
args = parser.parse_args()

BASE = args.base

spark = SparkSession.builder \
    .appName("AmazonReviewsCleaning") \
    .config("spark.sql.session.timeZone", "UTC") \
    .config("spark.sql.adaptive.enabled", "true") \
    .config("spark.sql.shuffle.partitions", "128") \
    .getOrCreate()

reviews = spark.read.parquet(
    f"{BASE}/processed/staged_reviews/*"
)

metadata = spark.read.parquet(
    f"{BASE}/processed/staged_metadata/*"
)

reviews = reviews.withColumn(
    "review_date",
    F.expr("timestamp_millis(timestamp)")
)

valid_date = (
    (F.col("review_date") >= F.lit("1996-05-01")) &
    (F.col("review_date") < F.lit("2023-10-01"))
)

valid_id = (
    F.col("parent_asin").isNotNull() &
    (F.length(F.trim("parent_asin")) > 0)
)

valid_rating = F.col("rating").between(1, 5)

def count_flag(condition, name):
    return F.sum(
        F.when(condition, 1).otherwise(0)
    ).alias(name)

quality = reviews.groupBy("category").agg(
    F.count("*").alias("raw_rows"),

    count_flag(
        F.col("_corrupt_record").isNotNull(),
        "corrupt_rows"
    ),

    count_flag(
        ~valid_id,
        "missing_product_id"
    ),

    count_flag(
        F.col("rating").isNull() | ~valid_rating,
        "invalid_rating"
    ),

    count_flag(
        F.col("review_date").isNull() | ~valid_date,
        "invalid_date"
    ),

    count_flag(
        F.col("text").isNull() |
        (F.length(F.trim("text")) == 0),
        "missing_text"
    )
)

quality.write.mode("overwrite").parquet(
    f"{BASE}/results/raw_data_quality"
)

clean = reviews.filter(
    F.col("_corrupt_record").isNull() &
    valid_id &
    valid_rating &
    valid_date
)

clean = clean.withColumn(
    "review_key",
    F.sha2(
        F.to_json(
            F.struct(
                "category",
                "parent_asin",
                "asin",
                "user_id",
                "timestamp",
                "rating",
                "title",
                "text",
                "helpful_vote",
                "verified_purchase"
            ),
            {"ignoreNullFields": "false"}
        ),
        256
    )
)

before_dedup = clean.groupBy("category").agg(
    F.count("*").alias("valid_before_dedup")
)

clean = clean.dropDuplicates(["review_key"])

clean = clean.withColumn(
    "review_month",
    F.date_format("review_date", "yyyy-MM")
).withColumn(
    "is_low_rating",
    F.when(F.col("rating") <= 2, 1).otherwise(0)
).withColumn(
    "text_length",
    F.length(F.coalesce("text", F.lit("")))
)

clean = clean.drop(
    "user_id",
    "_corrupt_record"
)

clean.write \
    .mode("overwrite") \
    .partitionBy("category", "review_month") \
    .parquet(f"{BASE}/processed/fact_review")

fact = spark.read.parquet(
    f"{BASE}/processed/fact_review"
)

after_dedup = fact.groupBy("category").agg(
    F.count("*").alias("clean_rows")
)

audit = quality.join(
    before_dedup, "category", "left"
).join(
    after_dedup, "category", "left"
).fillna(0)

audit = audit.withColumn(
    "duplicate_rows_removed",
    F.col("valid_before_dedup") -
    F.col("clean_rows")
)

audit.write.mode("overwrite").parquet(
    f"{BASE}/results/cleaning_audit"
)

# Product metadata

metadata = metadata.filter(
    F.col("_corrupt_record").isNull() &
    F.col("parent_asin").isNotNull() &
    (F.length(F.trim("parent_asin")) > 0)
).drop("_corrupt_record")

metadata = metadata.withColumn(
    "price_numeric",
    F.expr("try_cast(price AS DOUBLE)")
)

metadata = metadata.withColumn(
    "metadata_key",
    F.sha2(
        F.to_json(F.struct(*metadata.columns)),
        256
    )
)

w = Window.partitionBy(
    "category", "parent_asin"
).orderBy(
    F.col("rating_number").desc_nulls_last(),
    F.col("title").asc_nulls_last(),
    F.col("metadata_key").asc()
)

dim_product = metadata.withColumn(
    "rn", F.row_number().over(w)
).filter(
    F.col("rn") == 1
).drop(
    "rn", "metadata_key"
).withColumnRenamed(
    "title", "product_title"
)

dim_product.write \
    .mode("overwrite") \
    .partitionBy("category") \
    .parquet(f"{BASE}/processed/dim_product")

audit.show(truncate=False)

spark.stop()
