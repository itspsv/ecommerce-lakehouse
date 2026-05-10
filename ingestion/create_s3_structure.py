import boto3
from dotenv import load_dotenv
import os

load_dotenv()

s3 = boto3.client(
    "s3",
    aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID"),
    aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY"),
    region_name=os.getenv("AWS_REGION")
)

bucket = os.getenv("S3_BUCKET_NAME")

folders = [
    "bronze/products/",
    "bronze/users/",
    "bronze/orders/",
    "silver/products/",
    "silver/users/",
    "silver/orders/",
    "gold/revenue/",
    "gold/customers/",
    "gold/products/",
    "scripts/",
    "temp/"
]

for folder in folders:
    s3.put_object(Bucket=bucket, Key=folder)
    print(f"✅ Created: s3://{bucket}/{folder}")

print("\n🎉 S3 structure ready!")