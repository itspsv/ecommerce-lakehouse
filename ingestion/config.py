import os
from dotenv import load_dotenv

load_dotenv()

AWS_ACCESS_KEY_ID = os.getenv("AWS_ACCESS_KEY_ID")
AWS_SECRET_ACCESS_KEY = os.getenv("AWS_SECRET_ACCESS_KEY")
AWS_REGION = os.getenv("AWS_REGION")
S3_BUCKET_NAME = os.getenv("S3_BUCKET_NAME")

# API Config
FAKESTORE_BASE_URL = "https://fakestoreapi.com"

# S3 Paths
S3_RAW_PREFIX = "raw"
S3_PRODUCTS_PATH = f"{S3_RAW_PREFIX}/products"
S3_USERS_PATH = f"{S3_RAW_PREFIX}/users"
S3_ORDERS_PATH = f"{S3_RAW_PREFIX}/orders"