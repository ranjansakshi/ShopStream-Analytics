
import json
import random
import time
import uuid
from pathlib import Path
from datetime import datetime, timezone

from kafka import KafkaProducer


# =====================================
# 1. PROJECT CONFIGURATION
# =====================================

BASE_DIR = Path(__file__).resolve().parent.parent

CUSTOMERS_FILE = BASE_DIR / "producer" / "customers.json"
PRODUCTS_FILE = BASE_DIR / "producer" / "products.json"

OUTPUT_FILE = BASE_DIR / "data" / "raw" / "orders.jsonl"

KAFKA_TOPIC = "orders"
KAFKA_SERVER = "localhost:9092"


# =====================================
# 2. LOAD CUSTOMER AND PRODUCT DATA
# =====================================

def load_json_file(file_path):

    with open(file_path, "r", encoding="utf-8") as file:
        data = json.load(file)

    if isinstance(data, list):
        return data

    if isinstance(data, dict):
        for key in ["customers", "products", "data"]:
            if key in data and isinstance(data[key], list):
                return data[key]

    raise ValueError(f"Invalid JSON structure: {file_path}")


customers = load_json_file(CUSTOMERS_FILE)
products = load_json_file(PRODUCTS_FILE)

print("Customers loaded:", len(customers))
print("Products loaded:", len(products))


# =====================================
# 3. CONNECT TO KAFKA
# =====================================

producer = KafkaProducer(
    bootstrap_servers=[KAFKA_SERVER],

    value_serializer=lambda value: json.dumps(
        value
    ).encode("utf-8"),

    key_serializer=lambda key: key.encode("utf-8"),

    acks="all"
)

print("Connected to Kafka successfully!")


# =====================================
# 4. GENERATE REAL-TIME ORDERS
# =====================================

def generate_order():

    customer = random.choice(customers)
    product = random.choice(products)

    customer_id = customer.get(
        "customer_id", customer.get("id")
    )

    product_id = product.get(
        "product_id", product.get("id")
    )

    if customer_id is None or product_id is None:
        raise ValueError(
            "Customer or product ID is missing in JSON files."
        )

    quantity = random.randint(1, 5)

    price = float(product["price"])

    order = {
        "order_id": str(uuid.uuid4()),

        "customer_id": customer_id,

        "product_id": product_id,

        "product_name": product.get(
            "name", product.get("product_name", "Unknown")
        ),

        "quantity": quantity,

        "unit_price": price,

        "total_amount": round(
            quantity * price, 2
        ),

        "order_status": random.choice([
            "PLACED",
            "CONFIRMED",
            "SHIPPED",
            "DELIVERED"
        ]),

        "order_timestamp": datetime.now(
            timezone.utc
        ).isoformat()
    }

    return order


# =====================================
# 5. START REAL-TIME DATA GENERATOR
# =====================================

def start_generator():

    print("\nReal-Time E-Commerce Data Generator Started!")
    print("Sending orders to Kafka topic:", KAFKA_TOPIC)

    OUTPUT_FILE.parent.mkdir(
        parents=True, exist_ok=True
    )

    try:

        while True:

            order = generate_order()

            # Send order to Kafka
            future = producer.send(
                KAFKA_TOPIC,
                key=order["order_id"],
                value=order
            )

            # Confirm Kafka delivery
            metadata = future.get(timeout=10)

            # Save order in JSONL file
            with open(
                OUTPUT_FILE,
                "a",
                encoding="utf-8"
            ) as file:

                file.write(
                    json.dumps(order) + "\n"
                )

            print("\nNew Order Generated:")
            print(json.dumps(order, indent=4))

            print(
                f"Kafka Topic: {metadata.topic}"
            )

            print(
                f"Partition: {metadata.partition}"
            )

            print("-" * 50)

            # Generate one order every 3 seconds
            time.sleep(3)

    except KeyboardInterrupt:

        print("\nData Generator Stopped!")

    finally:

        producer.flush()
        producer.close()

        print("Kafka connection closed.")


# =====================================
# 6. MAIN PROGRAM
# =====================================

if __name__ == "__main__":

    start_generator()

