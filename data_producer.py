import json
import random
import time
from datetime import datetime, timedelta
from faker import Faker
from confluent_kafka import Producer
import uuid

fake = Faker()

# Configuration
KAFKA_BROKER = 'localhost:9092'
TOPICS = ['user_events', 'feedback', 'inventory_updates']

# Emotion labels as per client requirement
EMOTIONS = ['joy', 'happiness', 'sadness', 'anger', 'surprise', 'fear', 'disgust']

# Producer callback
def delivery_report(err, msg):
    if err is not None:
        print(f'Message delivery failed: {err}')
    else:
        pass # Successful delivery

# Initialize Producer
# Note: This will fail until Phase 0 Docker containers are fully up
def get_producer():
    p = Producer({'bootstrap.servers': KAFKA_BROKER})
    return p

def generate_product(product_id):
    categories = ['Electronics', 'Home & Kitchen', 'Books', 'Beauty', 'Sports', 'Grocery']
    brands = ['TechCorp', 'LivingStandard', 'PureBeauty', 'FitLife', 'BioNature']
    
    return {
        'product_id': product_id,
        'title': fake.sentence(nb_words=6),
        'brand': random.choice(brands),
        'category': random.choice(categories),
        'price': round(random.uniform(5.0, 2000.0), 2),
        'source': 'OpenFoodFacts' if random.random() > 0.5 else 'OnlineCatalog',
        'specifications': {
            'weight': f"{random.randint(1, 1000)}g",
            'dimensions': f"{random.randint(10, 100)}x{random.randint(10, 100)} cm",
            'energy_rating': random.choice(['A', 'B', 'C', 'D'])
        }
    }

def generate_client(client_id):
    return {
        'client_id': client_id,
        'name': fake.name(),
        'email': fake.email(),
        'profile': {
            'age': random.randint(18, 75),
            'interests': random.sample(['gaming', 'cooking', 'hiking', 'reading', 'traveling'], random.randint(1, 3)),
            'location_pref': 'Urban' if random.random() > 0.7 else 'Rural'
        },
        'location_id': random.randint(1, 4783) # Mapping to locations table
    }

def generate_interaction(client_id, product_id, session_id):
    event_types = ['view', 'click', 'add-to-cart', 'purchase']
    return {
        'client_id': client_id,
        'product_id': product_id,
        'session_id': session_id,
        'event_type': random.choice(event_types),
        'ts': datetime.utcnow().isoformat(),
        'metadata': {
            'device': random.choice(['Mobile', 'Desktop', 'Tablet']),
            'os': random.choice(['Android', 'iOS', 'Windows', 'MacOS']),
            'browser': random.choice(['Chrome', 'Safari', 'Firefox'])
        }
    }

def generate_review(client_id, product_id):
    return {
        'review_id': str(uuid.uuid4()),
        'client_id': client_id,
        'product_id': product_id,
        'text': fake.paragraph(nb_sentences=3),
        'rating': random.randint(1, 5),
        'emotion': random.choice(EMOTIONS) # Multi-label emotion
    }

def run_ingestion(limit=100):
    producer = get_producer()
    print(f"Starting Technical Producer ingestion for {limit} records...")
    
    for i in range(limit):
        # High volume simulation logic
        client_id = random.randint(1, 250000)
        product_id = random.randint(1, 3700000)
        session_id = random.randint(1, 500000)
        
        # 1. Product (Inventory Update)
        prod = generate_product(product_id)
        producer.produce('inventory_updates', key=str(product_id), value=json.dumps(prod), callback=delivery_report)
        
        # 2. Interaction
        interact = generate_interaction(client_id, product_id, session_id)
        producer.produce('user_events', key=str(client_id), value=json.dumps(interact))
        
        # 3. Review (Feedback)
        if random.random() > 0.8:
            rev = generate_review(client_id, product_id)
            producer.produce('feedback', key=str(client_id), value=json.dumps(rev))
            
        if i % 1000 == 0:
            producer.flush()
            print(f"Ingested {i} batches...")

    producer.flush()
    print("Ingestion batch complete.")

if __name__ == "__main__":
    # Pilot Ingestion for Phase 1 Report
    try:
        run_ingestion(limit=1000000)
    except Exception as e:
        print(f"Producer failed: {e}")
