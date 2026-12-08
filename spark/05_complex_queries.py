import argparse
from pyspark.sql import SparkSession, Window, functions as F
from pyspark import StorageLevel
p=argparse.ArgumentParser()
p.add_argument('--base',required=True)
p.add_argument('--start-month',default='2022-01')
p.add_argument('--end-month',default='2023-08')
p.add_argument('--monthly-min',type=int,default=20)
p.add_argument('--rate-threshold',type=float,default=.20)
p.add_argument('--min-streak',type=int,default=3)
p.add_argument('--total-min',type=int,default=100)
a=p.parse_args(); base=a.base.rstrip('/')
s=SparkSession.builder.appName('AmazonReviewsFinalQueries').config('spark.sql.session.timeZone','UTC').config('spark.sql.shuffle.partitions','128').config('spark.sql.adaptive.enabled','true').getOrCreate()
keys=['category','parent_asin']
def save(d,n):
 print('Writing '+n,flush=True); path=f'{base}/results/{n}'; d.write.mode('overwrite').parquet(path); return s.read.parquet(path)
m=s.read.parquet(base+'/processed/agg_product_month').select(*keys,'review_month','review_count','low_rating_count').withColumn('review_month',F.substring(F.col('review_month').cast('string'),1,7)).filter(F.col('review_month').between(a.start_month,a.end_month)&(F.col('review_count')>0)).withColumn('low_rating_rate',F.col('low_rating_count')/F.col('review_count')).persist(StorageLevel.DISK_ONLY)
m.createOrReplaceTempView('product_month')
c=save(s.sql('SELECT category, review_month, SUM(review_count) review_count, SUM(low_rating_count) low_rating_count, SUM(low_rating_count)/SUM(review_count) low_rating_rate FROM product_month GROUP BY category, review_month'),'analysis_category_month')
c.createOrReplaceTempView('category_month')
save(s.sql('SELECT category,SUM(review_count) review_count,SUM(low_rating_count) low_rating_count,SUM(low_rating_count)/SUM(review_count) low_rating_rate FROM category_month GROUP BY category'),'analysis_period_category_summary')
save(s.sql('SELECT *, low_rating_rate-LAG(low_rating_rate) OVER(PARTITION BY category ORDER BY review_month) AS rate_change FROM category_month'),'month_over_month')
tot=s.sql('SELECT category,parent_asin,SUM(review_count) total_reviews,SUM(low_rating_count) total_low_ratings, SUM(low_rating_count)/SUM(review_count) low_rating_rate,COUNT(*) active_months FROM product_month GROUP BY category,parent_asin').persist(StorageLevel.DISK_ONLY)
# One-at-a-time sensitivity; compute streaks for five distinct monthly rules.
rules=[('baseline',a.monthly_min,a.rate_threshold),('volume_10',10,a.rate_threshold),('volume_50',50,a.rate_threshold),('rate_15',a.monthly_min,.15),('rate_25',a.monthly_min,.25)]
r=s.createDataFrame(rules,['rule','monthly_min','rate_threshold'])
q=m.crossJoin(F.broadcast(r)).filter((F.col('review_count')>=F.col('monthly_min'))&(F.col('low_rating_rate')>=F.col('rate_threshold'))).withColumn('month_index',F.substring('review_month',1,4).cast('int')*12+F.substring('review_month',6,2).cast('int'))
w=Window.partitionBy(*keys,'rule').orderBy('month_index')
q=q.withColumn('island',F.col('month_index')-F.row_number().over(w))
st=q.groupBy(*keys,'rule','island').agg(F.count('*').alias('streak'),F.min('review_month').alias('streak_start'),F.max('review_month').alias('streak_end'))
w2=Window.partitionBy(*keys,'rule').orderBy(F.desc('streak'),F.desc('streak_end'))
st=st.withColumn('rn',F.row_number().over(w2)).filter('rn=1').drop('rn','island').withColumnRenamed('streak','max_streak')
joined=st.join(tot,keys).persist(StorageLevel.DISK_ONLY)
scenarios=[(x[0],x[0],a.min_streak,a.total_min) for x in rules]+[('streak_2','baseline',2,a.total_min),('streak_4','baseline',4,a.total_min),('total_50','baseline',a.min_streak,50),('total_200','baseline',a.min_streak,200)]
sc=s.createDataFrame(scenarios,['scenario','rule','minimum_streak','minimum_total'])
counts=joined.join(F.broadcast(sc),'rule').filter((F.col('max_streak')>=F.col('minimum_streak'))&(F.col('total_reviews')>=F.col('minimum_total'))).groupBy('category','scenario').agg(F.count('*').alias('candidate_count'))
save(m.select('category').distinct().crossJoin(sc.select('scenario')).join(counts,['category','scenario'],'left').fillna(0,subset=['candidate_count']),'query_sensitivity')
priority=joined.filter((F.col('rule')=='baseline')&(F.col('max_streak')>=a.min_streak)&(F.col('total_reviews')>=a.total_min)).drop('rule')
rank=Window.partitionBy('category').orderBy(F.desc('max_streak'),F.desc('total_low_ratings'),F.desc('low_rating_rate'),'parent_asin')
priority=priority.withColumn('priority_rank',F.row_number().over(rank))
dim=s.read.parquet(base+'/processed/dim_product').select(*keys,'product_title','price_numeric','store')
priority=save(priority.join(dim,keys,'left').withColumn('start_month',F.lit(a.start_month)).withColumn('end_month',F.lit(a.end_month)).withColumn('monthly_min',F.lit(a.monthly_min)).withColumn('rate_threshold',F.lit(a.rate_threshold)).withColumn('minimum_streak',F.lit(a.min_streak)).withColumn('minimum_total',F.lit(a.total_min)),'priority_products')
actual=priority.groupBy('category').agg(F.count('*').alias('actual_count'),F.countDistinct('parent_asin').alias('unique_count'))
if (a.start_month,a.end_month,a.monthly_min,a.rate_threshold,a.min_streak,a.total_min)==('2022-01','2023-08',20,.20,3,100):
 expected=s.read.parquet(base+'/results/eda_total_volume_retention').select('category',F.col('eligible_100').alias('expected_count'))
 validation=save(expected.join(actual,'category','full').withColumn('difference',F.col('actual_count')-F.col('expected_count')),'query_validation')
 rows=validation.collect(); assert len(rows)==3 and all(r.difference==0 and r.actual_count==r.unique_count for r in rows),rows
else:
 validation=save(actual,'query_validation'); assert all(r.actual_count==r.unique_count for r in validation.collect())
validation.show(); priority.filter('priority_rank <= 5').show(truncate=60)
joined.unpersist(); tot.unpersist(); m.unpersist(); print('ALL COMPLEX QUERY STAGES COMPLETED',flush=True); s.stop()
