import boto3
import snowflake.connector
import pandas as pd
import os
from dotenv import load_dotenv
import logging

logging.basicConfig(level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

load_dotenv()

# AWS Config
s3 = boto3.client(
    "s3",
    aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID"),
    aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY"),
    region_name=os.getenv("AWS_REGION")
)

# Snowflake Config
conn = snowflake.connector.connect(
    account="MVJTPZX-BM32869",
    user=os.getenv("SNOWFLAKE_USER"),
    password=os.getenv("SNOWFLAKE_PASSWORD"),
    warehouse="ECOM_WH",
    database="ECOM_LAKEHOUSE",
    schema="RAW",
    role="ACCOUNTADMIN"
)
cursor = conn.cursor()

cursor.execute("USE ROLE ACCOUNTADMIN")
cursor.execute("USE WAREHOUSE ECOM_WH")
cursor.execute("USE DATABASE ECOM_LAKEHOUSE")
cursor.execute("USE SCHEMA RAW")

bucket = os.getenv("S3_BUCKET_NAME")

def load_parquet_to_snowflake(s3_prefix, table_name):
    logger.info(f"Loading {table_name} from S3...")

    # List parquet files
    response = s3.list_objects_v2(
        Bucket=bucket,
        Prefix=s3_prefix
    )

    dfs = []
    for obj in response.get("Contents", []):
        if obj["Key"].endswith(".parquet"):
            local_path = f"/tmp/{table_name}.parquet"
            s3.download_file(bucket, obj["Key"], local_path)
            df = pd.read_parquet(local_path)
            dfs.append(df)

    if not dfs:
        logger.warning(f"No parquet files found for {table_name}")
        return

    combined_df = pd.concat(dfs, ignore_index=True)

    # Flatten any nested columns
    combined_df.columns = [c.upper() for c in combined_df.columns]

    # Write to Snowflake
    from snowflake.connector.pandas_tools import write_pandas
    success, nchunks, nrows, _ = write_pandas(
        conn,
        combined_df,
        table_name.upper(),
        auto_create_table=True,
        overwrite=True
    )

    logger.info(f"✅ Loaded {nrows} rows into {table_name}")

def main():
    logger.info("Starting Snowflake load...")

    load_parquet_to_snowflake("gold/revenue/", "raw_revenue")
    load_parquet_to_snowflake("gold/customers/", "raw_customers")
    load_parquet_to_snowflake("gold/products/", "raw_products")

    logger.info("🎉 All data loaded to Snowflake RAW schema!")
    cursor.close()
    conn.close()

if __name__ == "__main__":
    main()