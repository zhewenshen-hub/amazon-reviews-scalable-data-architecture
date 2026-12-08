import argparse
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    StringType, DoubleType,
    LongType, BooleanType
)

parser = argparse.ArgumentParser()
parser.add_argument("--base", required=True)
args = parser.parse_args()

BASE = args.base

spark = SparkSession.builder \
    .appName("AmazonReviewsIngestion") \
    .config("spark.sql.session.timeZone", "UTC") \
    .config("spark.sql.adaptive.enabled", "true") \
    .config("spark.sql.shuffle.partitions", "128") \
    .getOrCreate()

categories = [
    "Electronics",
    "Home_and_Kitchen",
    "Clothing_Shoes_and_Jewelry"
]

review_schema = StructType([
    StructField("rating", DoubleType(), True),
    StructField("title", StringType(), True),
    StructField("text", StringType(), True),
    StructField("asin", StringType(), True),
    StructField("parent_asin", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("timestamp", LongType(), True),
    StructField("helpful_vote", LongType(), True),
    StructField("verified_purchase", BooleanType(), True),
    StructField("_corrupt_record", StringType(), True)
])

metadata_schema = StructType([
    StructField("parent_asin", StringType(), True),
    StructField("title", StringType(), True),
    StructField("main_category", StringType(), True),
    StructField("price", StringType(), True),
    StructField("average_rating", DoubleType(), True),
    StructField("rating_number", LongType(), True),
    StructField("store", StringType(), True),
    StructField("_corrupt_record", StringType(), True)
])

for category in categories:

    print("Processing:", category)

    review_path = (
        f"{BASE}/raw/review_categories/"
        f"{category}.jsonl"
    )

    meta_path = (
        f"{BASE}/raw/meta_categories/"
        f"meta_{category}.jsonl"
    )

    reviews = spark.read \
        .schema(review_schema) \
        .option("mode", "PERMISSIVE") \
        .option("columnNameOfCorruptRecord",
                "_corrupt_record") \
        .json(review_path)

    reviews = reviews.withColumn(
        "category", F.lit(category)
    )

    reviews.write \
        .mode("overwrite") \
        .parquet(
            f"{BASE}/processed/staged_reviews/"
            f"{category}"
        )

    metadata = spark.read \
        .schema(metadata_schema) \
        .option("mode", "PERMISSIVE") \
        .option("columnNameOfCorruptRecord",
                "_corrupt_record") \
        .json(meta_path)

    metadata = metadata.withColumn(
        "category", F.lit(category)
    )

    metadata.write \
        .mode("overwrite") \
        .parquet(
            f"{BASE}/processed/staged_metadata/"
            f"{category}"
        )

    print("Finished:", category)

spark.stop()
