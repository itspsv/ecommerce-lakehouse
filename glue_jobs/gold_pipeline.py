# type: ignore
# Runs on AWS Glue runtime — imports not available locally

import sys
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import functions as F
from pyspark.sql.window import Window

args = getResolvedOptions(sys.argv, ['JOB_NAME', 'S3_BUCKET'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

bucket = args['S3_BUCKET']

print("Starting Gold pipeline...")

# Read silver layers
products_df = spark.read.parquet(f"s3://{bucket}/silver/products/")
users_df = spark.read.parquet(f"s3://{bucket}/silver/users/")
orders_df = spark.read.parquet(f"s3://{bucket}/silver/orders/")

# ── Gold 1: Daily Revenue ──────────────────────────────────
print("Building daily revenue...")

daily_revenue = orders_df \
    .filter(F.col("status") != "cancelled") \
    .groupBy("order_year", "order_month", "order_day") \
    .agg(
        F.sum("total_amount").alias("total_revenue"),
        F.count("order_id").alias("total_orders"),
        F.avg("total_amount").alias("avg_order_value"),
        F.countDistinct("user_id").alias("unique_customers")
    ) \
    .withColumn("gold_timestamp", F.current_timestamp()) \
    .orderBy("order_year", "order_month", "order_day")

daily_revenue.write.mode("overwrite").parquet(
    f"s3://{bucket}/gold/revenue/"
)
print(f"✅ Daily revenue: {daily_revenue.count()} records")

# ── Gold 2: Customer RFM Segmentation ─────────────────────
print("Building customer RFM segmentation...")

# Recency — days since last order
max_date = orders_df.agg(
    F.max("order_date")
).collect()[0][0]

recency_df = orders_df \
    .filter(F.col("status") != "cancelled") \
    .groupBy("user_id") \
    .agg(
        F.max("order_date").alias("last_order_date"),
        F.count("order_id").alias("frequency"),
        F.sum("total_amount").alias("monetary")
    ) \
    .withColumn(
        "recency_days",
        F.datediff(F.lit(max_date), F.col("last_order_date"))
    )

# Score each dimension 1-5
recency_window = Window.orderBy(F.col("recency_days").desc())
frequency_window = Window.orderBy(F.col("frequency"))
monetary_window = Window.orderBy(F.col("monetary"))

rfm_df = recency_df \
    .withColumn("r_score",
        F.ntile(5).over(recency_window)
    ) \
    .withColumn("f_score",
        F.ntile(5).over(frequency_window)
    ) \
    .withColumn("m_score",
        F.ntile(5).over(monetary_window)
    ) \
    .withColumn("rfm_score",
        F.col("r_score") + F.col("f_score") + F.col("m_score")
    ) \
    .withColumn("customer_segment",
        F.when(F.col("rfm_score") >= 13, "Champions")
         .when(F.col("rfm_score") >= 10, "Loyal Customers")
         .when(F.col("rfm_score") >= 7, "Potential Loyalists")
         .when(F.col("rfm_score") >= 4, "At Risk")
         .otherwise("Lost")
    )

# Join with user details
customer_rfm = rfm_df.join(
    users_df.select("id", "username", "email", "city"),
    rfm_df.user_id == users_df.id,
    "left"
).withColumn("gold_timestamp", F.current_timestamp()) \
 .select(
    "user_id",
    "username",
    "email",
    "city",
    "recency_days",
    "frequency",
    "monetary",
    "r_score",
    "f_score",
    "m_score",
    "rfm_score",
    "customer_segment",
    "gold_timestamp"
)

customer_rfm.write.mode("overwrite").parquet(
    f"s3://{bucket}/gold/customers/"
)
print(f"✅ Customer RFM: {customer_rfm.count()} records")

# ── Gold 3: Product Performance ────────────────────────────
print("Building product performance...")

# Explode products array from orders
orders_exploded = orders_df \
    .filter(F.col("status") != "cancelled") \
    .withColumn("product", F.explode(F.col("products")))

product_performance = orders_exploded \
    .groupBy(
        F.col("product.product_id").alias("product_id"),
        F.col("product.title").alias("title"),
        F.col("product.category").alias("category")
    ) \
    .agg(
        F.sum("product.quantity").alias("total_quantity_sold"),
        F.sum(
            F.col("product.price") * F.col("product.quantity")
        ).alias("total_revenue"),
        F.count("order_id").alias("order_count"),
        F.avg("product.price").alias("avg_price")
    ) \
    .withColumn("gold_timestamp", F.current_timestamp()) \
    .orderBy(F.col("total_revenue").desc())

product_performance.write.mode("overwrite").parquet(
    f"s3://{bucket}/gold/products/"
)
print(f"✅ Product performance: {product_performance.count()} records")

print("🎉 Gold pipeline complete!")
job.commit()