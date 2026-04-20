import os, json, time, random
from datetime import datetime
from faker import Faker
from kafka import KafkaProducer

fake = Faker()

producer = KafkaProducer(
    bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP", "kafka:29092"),
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

TOPIC = os.getenv("TOPIC", "events")
DELAY = int(os.getenv("DELAY_MS", 500)) / 1000
CATEGORIES = ["electronics", "clothing", "food", "sports", "books"]

def generate_event():
    return {
        "event_id":    fake.uuid4(),
        "user_id":     fake.numerify("USR-#####"),
        "product_id":  fake.numerify("PROD-###"),
        "category":   random.choice(CATEGORIES),
        "amount":     round(random.uniform(5.0, 500.0), 2),
        "quantity":   random.randint(1, 10),
        "country":    fake.country_code(),
        "timestamp":  datetime.utcnow().isoformat()
    }

if __name__ == "__main__":
    print(f"Producing to topic '{TOPIC}' every {DELAY}s...")
    while True:
        event = generate_event()
        producer.send(TOPIC, event)
        print(f"→ {event['event_id'][:8]}  ${event['amount']}")
        time.sleep(DELAY)