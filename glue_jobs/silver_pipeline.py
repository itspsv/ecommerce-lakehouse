# type: ignore
# Runs on AWS Glue runtime — imports not available locally

import sys
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType

args = getResolvedOptions(sys.argv, ['JOB_NAME', 'S3_BUCKET'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

bucket = args['S3_BUCKET']

print("Starting Silver pipeline...")

# ── Silver Products ────────────────────────────────────────
print("Processing silver products...")
products_df = spark.read.parquet(f"s3://{bucket}/bronze/products/")

silver_products = products_df \
    .dropDuplicates(["id"]) \
    .filter(F.col("id").isNotNull()) \
    .filter(F.col("price").isNotNull()) \
    .withColumn("price", F.col("price").cast(DoubleType())) \
    .withColumn("title", F.trim(F.col("title"))) \
    .withColumn("category", F.lower(F.trim(F.col("category")))) \
    .withColumn("silver_timestamp", F.current_timestamp()) \
    .withColumn("layer", F.lit("silver")) \
    .select(
        "id",
        "title",
        "price",
        "category",
        "description",
        "silver_timestamp",
        "layer"
    )

silver_products.write.mode("overwrite").parquet(
    f"s3://{bucket}/silver/products/"
)
print(f"✅ Silver products: {silver_products.count()} records")

# ── Silver Users ───────────────────────────────────────────
print("Processing silver users...")
users_df = spark.read.parquet(f"s3://{bucket}/bronze/users/")

silver_users = users_df \
    .dropDuplicates(["id"]) \
    .filter(F.col("id").isNotNull()) \
    .filter(F.col("email").isNotNull()) \
    .withColumn("email", F.lower(F.trim(F.col("email")))) \
    .withColumn("username", F.lower(F.trim(F.col("username")))) \
    .withColumn(
        "full_name",
        F.concat_ws(" ",
            F.col("name.firstname"),
            F.col("name.lastname")
        )
    ) \
    .withColumn("city", F.col("address.city")) \
    .withColumn("zipcode", F.col("address.zipcode")) \
    .withColumn("silver_timestamp", F.current_timestamp()) \
    .withColumn("layer", F.lit("silver")) \
    .select(
        "id",
        "username",
        "email",
        "full_name",
        "city",
        "zipcode",
        "phone",
        "silver_timestamp",
        "layer"
    )

silver_users.write.mode("overwrite").parquet(
    f"s3://{bucket}/silver/users/"
)
print(f"✅ Silver users: {silver_users.count()} records")

# ── Silver Orders ──────────────────────────────────────────
print("Processing silver orders...")
orders_df = spark.read.parquet(f"s3://{bucket}/bronze/orders/")

# Explode nested products array into individual rows
silver_orders = orders_df \
    .dropDuplicates(["order_id"]) \
    .filter(F.col("order_id").isNotNull()) \
    .filter(F.col("user_id").isNotNull()) \
    .withColumn("order_date",
        F.to_timestamp(F.col("order_date"))
    ) \
    .withColumn("status", F.lower(F.trim(F.col("status")))) \
    .withColumn("total_amount",
        F.col("total_amount").cast(DoubleType())
    ) \
    .withColumn("order_year", F.year(F.col("order_date"))) \
    .withColumn("order_month", F.month(F.col("order_date"))) \
    .withColumn("order_day", F.dayofmonth(F.col("order_date"))) \
    .withColumn("silver_timestamp", F.current_timestamp()) \
    .withColumn("layer", F.lit("silver")) \
    .select(
        "order_id",
        "user_id",
        "order_date",
        "order_year",
        "order_month",
        "order_day",
        "status",
        "total_amount",
        "products",
        "silver_timestamp",
        "layer"
    )

silver_orders.write.mode("overwrite").parquet(
    f"s3://{bucket}/silver/orders/"
)
print(f"✅ Silver orders: {silver_orders.count()} records")

print("🎉 Silver pipeline complete!")
job.commit()