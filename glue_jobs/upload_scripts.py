import boto3
import os
from dotenv import load_dotenv

load_dotenv()

s3 = boto3.client(
    "s3",
    aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID"),
    aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY"),
    region_name=os.getenv("AWS_REGION")
)

bucket = os.getenv("S3_BUCKET_NAME")

scripts = [
    "glue_jobs/bronze_pipeline.py",
    "glue_jobs/silver_pipeline.py",
    "glue_jobs/gold_pipeline.py"
]

for script in scripts:
    script_name = os.path.basename(script)
    s3.upload_file(script, bucket, f"scripts/{script_name}")
    print(f"✅ Uploaded: s3://{bucket}/scripts/{script_name}")

print("\n🎉 All scripts uploaded!")