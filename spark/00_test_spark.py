from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("AmazonReviewsSparkTest") \
    .getOrCreate()

print("Spark version:", spark.version)
print("Spark master:", spark.sparkContext.master)
print("Default parallelism:",
      spark.sparkContext.defaultParallelism)

df = spark.range(0, 1000000, 1, 32)

print("Partitions:", df.rdd.getNumPartitions())
print("Total rows:", df.count())

df.selectExpr("id % 10 AS group_id") \
    .groupBy("group_id") \
    .count() \
    .orderBy("group_id") \
    .show()

spark.stop()
