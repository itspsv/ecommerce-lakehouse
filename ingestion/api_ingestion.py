import json
import logging
import boto3
import requests
from faker import Faker
from datetime import datetime, timedelta
import random
from config import (
    AWS_ACCESS_KEY_ID,
    AWS_SECRET_ACCESS_KEY,
    AWS_REGION,
    S3_BUCKET_NAME,
    FAKESTORE_BASE_URL,
    S3_PRODUCTS_PATH,
    S3_USERS_PATH,
    S3_ORDERS_PATH,
)

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

fake = Faker()

# ── S3 Client ─────────────────────────────────────────────
def get_s3_client():
    return boto3.client(
        "s3",
        aws_access_key_id=AWS_ACCESS_KEY_ID,
        aws_secret_access_key=AWS_SECRET_ACCESS_KEY,
        region_name=AWS_REGION,
    )

# ── Upload to S3 ───────────────────────────────────────────
def upload_to_s3(s3_client, data, s3_path, filename):
    key = f"{s3_path}/{filename}"
    s3_client.put_object(
        Bucket=S3_BUCKET_NAME,
        Key=key,
        Body=json.dumps(data, indent=2),
        ContentType="application/json",
    )
    logger.info(f"Uploaded {len(data)} records to s3://{S3_BUCKET_NAME}/{key}")

# ── Fetch Products ─────────────────────────────────────────
def fetch_products():
    logger.info("Fetching products from FakeStore API...")
    response = requests.get(f"{FAKESTORE_BASE_URL}/products", timeout=10)
    response.raise_for_status()
    products = response.json()
    logger.info(f"Fetched {len(products)} products")
    return products

# ── Fetch Users ────────────────────────────────────────────
def fetch_users():
    logger.info("Fetching users from FakeStore API...")
    response = requests.get(f"{FAKESTORE_BASE_URL}/users", timeout=10)
    response.raise_for_status()
    api_users = response.json()

    # Generate extra synthetic users using Faker
    logger.info("Generating synthetic users with Faker...")
    synthetic_users = []
    for i in range(100):
        synthetic_users.append({
            "id": 1000 + i,
            "email": fake.email(),
            "username": fake.user_name(),
            "password": fake.password(),
            "name": {
                "firstname": fake.first_name(),
                "lastname": fake.last_name()
            },
            "address": {
                "city": fake.city(),
                "street": fake.street_name(),
                "number": random.randint(1, 999),
                "zipcode": fake.zipcode(),
                "geolocation": {
                    "lat": str(fake.latitude()),
                    "long": str(fake.longitude())
                }
            },
            "phone": fake.phone_number()
        })

    all_users = api_users + synthetic_users
    logger.info(f"Total users: {len(all_users)}")
    return all_users

# ── Generate Synthetic Orders ──────────────────────────────
def generate_orders(users, products, num_orders=500):
    logger.info(f"Generating {num_orders} synthetic orders...")
    orders = []
    statuses = ["pending", "processing", "shipped", "delivered", "cancelled"]

    for i in range(num_orders):
        user = random.choice(users)
        num_items = random.randint(1, 5)
        selected_products = random.sample(products, min(num_items, len(products)))

        order_date = fake.date_time_between(
            start_date="-90d",
            end_date="now"
        )

        orders.append({
            "order_id": 10000 + i,
            "user_id": user["id"],
            "order_date": order_date.isoformat(),
            "status": random.choice(statuses),
            "products": [
                {
                    "product_id": p["id"],
                    "title": p["title"],
                    "price": p["price"],
                    "quantity": random.randint(1, 5),
                    "category": p["category"]
                }
                for p in selected_products
            ],
            "total_amount": round(
                sum(p["price"] * random.randint(1, 5) for p in selected_products), 2
            ),
            "shipping_address": {
                "city": fake.city(),
                "street": fake.street_address(),
                "zipcode": fake.zipcode()
            }
        })

    logger.info(f"Generated {len(orders)} orders")
    return orders

# ── Main ───────────────────────────────────────────────────
def main():
    logger.info("Starting ingestion pipeline...")
    s3_client = get_s3_client()

    # Timestamp for this run
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")

    # Fetch and upload products
    products = fetch_products()
    upload_to_s3(s3_client, products, S3_PRODUCTS_PATH, f"products_{timestamp}.json")

    # Fetch and upload users
    users = fetch_users()
    upload_to_s3(s3_client, users, S3_USERS_PATH, f"users_{timestamp}.json")

    # Generate and upload orders
    orders = generate_orders(users, products, num_orders=500)
    upload_to_s3(s3_client, orders, S3_ORDERS_PATH, f"orders_{timestamp}.json")

    logger.info("✅ Ingestion complete!")

if __name__ == "__main__":
    main()