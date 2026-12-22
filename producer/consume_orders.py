
import json
from kafka import KafkaConsumer

# Kafka configuration
KAFKA_TOPIC = "orders"
KAFKA_SERVER = "localhost:9092"

# Create Kafka Consumer
consumer = KafkaConsumer(
    KAFKA_TOPIC,
    bootstrap_servers=[KAFKA_SERVER],
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    group_id="ecommerce-consumer-group",
    value_deserializer=lambda value: json.loads(
        value.decode("utf-8")
    )
)

print("Connected to Kafka successfully!")
print("Waiting for real-time orders...\n")

try:
    for message in consumer:
        order = message.value

        print("=" * 50)
        print("NEW ORDER RECEIVED")
        print("=" * 50)

        print(json.dumps(order, indent=4))

        print("Topic:", message.topic)
        print("Partition:", message.partition)
        print("Offset:", message.offset)

except KeyboardInterrupt:
    print("\nConsumer stopped.")

finally:
    consumer.close()
