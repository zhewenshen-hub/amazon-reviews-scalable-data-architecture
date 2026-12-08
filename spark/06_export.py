import argparse
from pyspark.sql import SparkSession, Window, functions as F
from pyspark import StorageLevel
p=argparse.ArgumentParser(); p.add_argument('--base',required=True); p.add_argument('--top-products',type=int,default=100); p.add_argument('--evidence-per-product',type=int,default=20); p.add_argument('--ai-per-stratum',type=int,default=50); a=p.parse_args(); b=a.base.rstrip('/')
s=SparkSession.builder.appName('AmazonReviewsFinalExport').config('spark.sql.session.timeZone','UTC').config('spark.sql.shuffle.partitions','128').config('spark.sql.adaptive.enabled','true').getOrCreate()
keys=['category','parent_asin']
def write(d,n,fmt='json',small=False):
 print('Exporting '+n,flush=True); path=b+'/exports/'+n; w=(d.coalesce(1) if small else d).write.mode('overwrite'); w.option('header',True).csv(path) if fmt=='csv' else w.json(path); return path
priority=s.read.parquet(b+'/results/priority_products'); config=priority.select('start_month','end_month').distinct().collect(); assert len(config)==1; start,end=config[0]
for n in ['category_overview','rating_distribution','monthly_trends','text_length_profile','product_volume_profile','metadata_profile','cleaning_audit','join_coverage','join_validation','analysis_period_category_summary','month_over_month','query_sensitivity','query_validation']:
 write(s.read.parquet(b+'/results/'+n),n,'csv',True)
top=priority.filter(F.col('priority_rank')<=a.top_products); write(top,'priority_products'); topkeys=top.select(*keys)
month=s.read.parquet(b+'/processed/agg_product_month').withColumn('review_month',F.substring(F.col('review_month').cast('string'),1,7)).filter(F.col('review_month').between(start,end))
write(month.join(F.broadcast(topkeys),keys),'product_month')
# Fixed bounded validation partition, independent of priority screening.
vkeys=month.filter((F.col('category')=='Electronics')&(F.col('review_month')=='2023-01')).orderBy(F.desc('review_count'),'parent_asin').limit(20).select(*keys,'review_month')
expected=month.join(F.broadcast(vkeys),keys+['review_month']).select(*keys,'review_month','review_count','low_rating_count',(F.col('low_rating_count')/F.col('review_count')).alias('low_rating_rate'))
assert expected.count()>0; write(expected,'validation_expected','csv',True)
f=s.read.parquet(b+'/processed/fact_review').filter(F.col('review_month').cast('string').between(start,end+'-31')).select(*keys,'review_month','review_key','rating','title','text','review_date','text_length').withColumn('review_month',F.substring(F.col('review_month').cast('string'),1,7)).filter(F.col('review_month').between(start,end))
# Only retain review-level data needed for top-product evidence or validation.
selected=f.join(F.broadcast(topkeys),keys).filter((F.col('rating')<=2)&(F.col('text_length')>0)).persist(StorageLevel.DISK_ONLY)
w=Window.partitionBy(*keys).orderBy(F.desc('review_date'),'review_key')
evidence=selected.withColumn('rn',F.row_number().over(w)).filter(F.col('rn')<=a.evidence_per_product).select(*keys,'review_key','review_month','rating',F.substring('title',1,300).alias('title'),F.substring('text',1,4000).alias('text'))
write(evidence,'review_evidence')
# Deterministic stratified sample of negative reviews from priority products only.
w=Window.partitionBy('category','rating').orderBy(F.xxhash64('review_key',F.lit(42)),'review_key')
ai=selected.withColumn('rn',F.row_number().over(w)).filter(F.col('rn')<=a.ai_per_stratum).withColumn('split',F.when(F.col('rn')<=10,'evaluation').otherwise('development')).select(*keys,'review_key','review_month','rating',F.substring('title',1,300).alias('title'),F.substring('text',1,4000).alias('text'),'split')
write(ai,'ai_sample'); selected.unpersist()
# Separate scan pruned to the validation month; no review text exported.
v=s.read.parquet(b+'/processed/fact_review').filter(F.col('category')=='Electronics').filter(F.substring(F.col('review_month').cast('string'),1,7)=='2023-01').select(*keys,'review_month','review_key','rating').withColumn('review_month',F.substring(F.col('review_month').cast('string'),1,7)).join(F.broadcast(vkeys),keys+['review_month'])
write(v,'validation_reviews'); print('ALL EXPORT STAGES COMPLETED',flush=True); s.stop()
