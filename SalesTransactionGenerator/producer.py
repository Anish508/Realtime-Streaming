from faker import Faker
from confluent_kafka import Producer
import random
from datetime import datetime, UTC
import json
import time

fake = Faker()


product_catalog = {
    "laptop": {
        "category": "electronics",
        "price_range": (500, 1500),
        "brands": ["apple", "dell", "hp"]
    },
    "mobile": {
        "category": "electronics",
        "price_range": (200, 1200),
        "brands": ["samsung", "oneplus", "mi"]
    },
    "tablet": {
        "category": "electronics",
        "price_range": (150, 800),
        "brands": ["apple", "samsung", "lenovo"]
    },
    "watch": {
        "category": "fashion",
        "price_range": (50, 500),
        "brands": ["fastrack", "titan", "noise"]
    },
    "headphone": {
        "category": "electronics",
        "price_range": (20, 300),
        "brands": ["boat", "sony", "jbl"]
    },
    "speaker": {
        "category": "electronics",
        "price_range": (30, 400),
        "brands": ["sony", "boat", "jbl"]
    },

    # NEW CATEGORY 1
    "sofa": {
        "category": "furniture",
        "price_range": (300, 2000),
        "brands": ["ikea", "urban_ladder", "home_center"]
    },

    # NEW CATEGORY 2
    "shoes": {
        "category": "sports",
        "price_range": (40, 300),
        "brands": ["nike", "adidas", "puma"]
    },

    # NEW CATEGORY 3
    "book": {
        "category": "books",
        "price_range": (10, 80),
        "brands": ["penguin", "harpercollins", "scholastic"]
    },

    # NEW CATEGORY 4
    "protein_powder": {
        "category": "health",
        "price_range": (25, 150),
        "brands": ["optimum_nutrition", "muscletech", "myprotein"]
    },

    # NEW CATEGORY 5
    "toy_car": {
        "category": "toys",
        "price_range": (15, 120),
        "brands": ["hotwheels", "lego", "matchbox"]
    }
}


def generate_sales_transaction():
    user = fake.simple_profile()

    product_name = random.choice(list(product_catalog.keys()))
    product_info = product_catalog[product_name]

    product_price = round(
        random.uniform(*product_info["price_range"]), 2
    )

    product_quantity = random.randint(1, 5)

    return {
        "transactionId": fake.uuid4(),
        "productId": f"product_{product_name}",
        "productName": product_name,
        "productCategory": product_info["category"],
        "productPrice": product_price,
        "productQuantity": product_quantity,
        "productBrand": random.choice(product_info["brands"]),
        "currency": random.choice(["USD", "INR"]),
        "customerId": user["username"],
        "transactionDate": datetime.now(UTC).isoformat(timespec='milliseconds').replace('+00:00', 'Z'),
        "paymentMethod": random.choice(
            ["credit_card", "debit_card", "online_transfer"]
        ),
        "totalAmount": round(product_price * product_quantity, 2)
    }


def delivery_report(err, msg):
    if err is not None:
        print(f"❌ Delivery failed: {err}")
    else:
        print(f"✅ Delivered to {msg.topic()} [{msg.partition()}]")


def main():
    topic = "financial_transactions"

    producer = Producer({
        "bootstrap.servers": "localhost:9092"
    })

    start_time = datetime.now()

    while (datetime.now() - start_time).seconds < 120:
        try:
            transaction = generate_sales_transaction()

            value = json.dumps(transaction).encode('utf-8')

            producer.produce(
                topic=topic,
                key=transaction["transactionId"].encode('utf-8'),
                value=value,
                on_delivery=delivery_report
            )

            producer.poll(0)

            print(transaction)

            time.sleep(3)

        except BufferError:
            print("⚠️ Buffer full, waiting...")
            time.sleep(1)

        except Exception as e:
            print(f"Error: {e}")

    producer.flush()


if __name__ == "__main__":
    main()