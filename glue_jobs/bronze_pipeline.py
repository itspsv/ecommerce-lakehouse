import sys
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import functions as F
from datetime import datetime

# Initialize Glue context
args = getResolvedOptions(sys.argv, ['JOB_NAME', 'S3_BUCKET'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

bucket = args['S3_BUCKET']
timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")

print(f"Starting Bronze pipeline for bucket: {bucket}")

# ── Bronze Products ────────────────────────────────────────
print("Processing products...")
products_df = spark.read.option("multiline", "true").json(
    f"s3://{bucket}/raw/products/"
)

products_bronze = products_df.withColumn(
    "ingestion_timestamp", F.current_timestamp()
).withColumn(
    "source", F.lit("fakestoreapi")
).withColumn(
    "layer", F.lit("bronze")
)

products_bronze.write.mode("overwrite").parquet(
    f"s3://{bucket}/bronze/products/"
)
print(f"✅ Bronze products written: {products_bronze.count()} records")

# ── Bronze Users ───────────────────────────────────────────
print("Processing users...")
users_df = spark.read.option("multiline", "true").json(
    f"s3://{bucket}/raw/users/"
)

users_bronze = users_df.withColumn(
    "ingestion_timestamp", F.current_timestamp()
).withColumn(
    "source", F.lit("fakestoreapi")
).withColumn(
    "layer", F.lit("bronze")
)

users_bronze.write.mode("overwrite").parquet(
    f"s3://{bucket}/bronze/users/"
)
print(f"✅ Bronze users written: {users_bronze.count()} records")

# ── Bronze Orders ──────────────────────────────────────────
print("Processing orders...")
orders_df = spark.read.option("multiline", "true").json(
    f"s3://{bucket}/raw/orders/"
)

orders_bronze = orders_df.withColumn(
    "ingestion_timestamp", F.current_timestamp()
).withColumn(
    "source", F.lit("fakestoreapi")
).withColumn(
    "layer", F.lit("bronze")
)

orders_bronze.write.mode("overwrite").parquet(
    f"s3://{bucket}/bronze/orders/"
)
print(f"✅ Bronze orders written: {orders_bronze.count()} records")

print("🎉 Bronze pipeline complete!")
job.commit()