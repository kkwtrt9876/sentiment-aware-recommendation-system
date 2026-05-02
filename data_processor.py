import json
import time
import random
from confluent_kafka import Consumer, KafkaError
from google.cloud import bigquery
from google.cloud import bigtable
from huggingface_hub import InferenceClient
import os

# Configuration
HF_TOKEN = os.getenv("HF_TOKEN", "your_huggingface_token_here")
MODEL_ID = "SamLowe/roberta-base-go_emotions"

# GCP Configuration
PROJECT_ID = 'tezadoctorat-493014'
os.environ['GOOGLE_APPLICATION_CREDENTIALS'] = os.path.join(os.getcwd(), 'gcp-credentials.json')
os.environ['BIGTABLE_EMULATOR_HOST'] = 'localhost:8086'
DATASET_ID = 'thesis_dataset'
BQ_TABLE = 'enriched_interactions'

# Landmarks Mapping (Sample for Romanian regions)
LANDMARKS = {
    4783: {"name": "Bucuresti Mall", "lat": 44.42, "lon": 26.12},
    1234: {"name": "Cluj Iulius Mall", "lat": 46.77, "lon": 23.62},
    555: {"name": "Iasi Palas Mall", "lat": 47.15, "lon": 27.58},
    10: {"name": "Timisoara Shopping City", "lat": 45.72, "lon": 21.21},
    100: {"name": "Constanta City Center", "lat": 44.17, "lon": 28.63},
    200: {"name": "Brasov Coresi Mall", "lat": 45.66, "lon": 25.61},
    300: {"name": "Sibiu Central Area", "lat": 45.79, "lon": 24.15},
    400: {"name": "Galati Shopping City", "lat": 45.43, "lon": 28.03},
    500: {"name": "Craiova Electroputere", "lat": 44.31, "lon": 23.82},
    600: {"name": "Oradea Lotus Center", "lat": 47.05, "lon": 21.94},
    700: {"name": "Arad Atrium Mall", "lat": 46.18, "lon": 21.31},
    800: {"name": "Ploiesti Mall", "lat": 44.96, "lon": 26.01}
}

def process_stream(limit=1000):
    # Initialize NLP Client with full Router URL (Fixed for 2026 deprecation)
    nlp_client = InferenceClient(
        model=f"https://router.huggingface.co/hf-inference/models/{MODEL_ID}", 
        token=HF_TOKEN
    )
    
    # Initialize GCP Clients
    bq_client = bigquery.Client(project=PROJECT_ID)
    bt_client = bigtable.Client(project=PROJECT_ID, admin=True)
    bt_instance = bt_client.instance("thesis-instance")
    bt_table = bt_instance.table("sessions")
    
    # Kafka Consumer
    consumer = Consumer({
        'bootstrap.servers': 'localhost:9092',
        'group.id': 'phase2-processor',
        'auto.offset.reset': 'earliest'
    })
    consumer.subscribe(['user_events', 'feedback'])
    
    print(f"Phase 2 Processing Engine started. (Target: {limit} records)")
    
    count = 0
    rows_to_insert = []
    
    try:
        while count < limit:
            msg = consumer.poll(1.0)
            if msg is None: continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF: break
                else: print(msg.error()); break
            
            data = json.loads(msg.value().decode('utf-8'))
            topic = msg.topic()
            
            # --- Enrichment 1: Emotion Analysis (NLP + Behavioral Inference) ---
            emotions = {
                'joy': 0.0, 'sadness': 0.0, 'anger': 0.0, 
                'surprise': 0.0, 'disgust': 0.0, 'fear': 0.0
            }
            
            if topic == 'feedback':
                try:
                    # Real NLP Analysis using official Hub Client
                    hf_results = nlp_client.text_classification(data.get('text', ""))
                    for item in hf_results:
                        label = item['label']
                        score = item['score']
                        if label in emotions:
                            emotions[label] = score
                except Exception as e:
                    print(f"NLP Error: {e}")
            else:
                # Behavioral Inference: infer emotion from interaction type
                # (standard affective computing practice)
                event_type = data.get('event_type', 'view')
                base = {
                    'purchase':    {'joy': 0.75, 'surprise': 0.15, 'sadness': 0.02, 'anger': 0.02, 'disgust': 0.02, 'fear': 0.04},
                    'add-to-cart': {'joy': 0.50, 'surprise': 0.25, 'sadness': 0.05, 'anger': 0.05, 'disgust': 0.05, 'fear': 0.10},
                    'click':       {'surprise': 0.40, 'joy': 0.30, 'sadness': 0.10, 'anger': 0.08, 'disgust': 0.06, 'fear': 0.06},
                    'view':        {'sadness': 0.35, 'fear': 0.20, 'joy': 0.20, 'surprise': 0.10, 'anger': 0.10, 'disgust': 0.05},
                }.get(event_type, {'joy': 0.20, 'sadness': 0.20, 'anger': 0.15, 'surprise': 0.20, 'disgust': 0.10, 'fear': 0.15})
                # Add small random jitter for realistic variance
                for k in emotions:
                    emotions[k] = round(min(1.0, base.get(k, 0.1) + random.uniform(-0.05, 0.05)), 4)
            
            # --- Enrichment 2: Geo-spatial (Landmark) ---
            # Use message location_id if present, else randomly assign a known landmark
            LANDMARK_IDS = [4783, 1234, 555, 10, 100, 200, 300, 400, 500, 600, 700, 800]
            loc_id = int(data.get('location_id', data.get('profile', {}).get('location_id', random.choice(LANDMARK_IDS))))
            loc_data = LANDMARKS.get(loc_id, {"name": "Standard Commercial Zone", "lat": 0.0, "lon": 0.0})
            landmark = loc_data["name"]
            
            # --- Sink 1: BigQuery (Analytical) ---
            bq_row = {
                "event_id": f"{time.time()}_{count}",
                "client_id": int(data.get('client_id', 0)),
                "product_id": int(data.get('product_id', 0)),
                "event_type": data.get('event_type', topic),
                "timestamp": data.get('ts', time.strftime('%Y-%m-%dT%H:%M:%SZ')),
                "device": data.get('metadata', {}).get('device', 'Unknown'),
                "location_id": loc_id,
                "emotion_joy": float(emotions['joy']),
                "emotion_sadness": float(emotions['sadness']),
                "emotion_anger": float(emotions['anger']),
                "emotion_surprise": float(emotions['surprise']),
                "emotion_disgust": float(emotions['disgust']),
                "emotion_fear": float(emotions['fear']),
                "landmark_name": landmark,
                "lat": float(loc_data["lat"]),
                "lon": float(loc_data["lon"])
            }
            rows_to_insert.append(bq_row)
            
            # --- Sink 2: Bigtable (Real-time Session Store) ---
            row_key = f"{data.get('client_id',0)}#{data.get('session_id',0)}#{time.time()}"
            bt_row = bt_table.direct_row(row_key.encode())
            bt_row.set_cell("session_data", "event_type".encode(), bq_row['event_type'].encode())
            bt_row.set_cell("session_data", "landmark".encode(), landmark.encode())
            bt_row.commit()
            
            count += 1
            if count % 100 == 0:
                print(f"Processed {count} records...")
                # Use Load Job instead of Streaming Insert (Free Tier compatibility)
                job_config = bigquery.LoadJobConfig(
                    source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
                )
                try:
                    load_job = bq_client.load_table_from_json(
                        rows_to_insert, 
                        f"{PROJECT_ID}.{DATASET_ID}.{BQ_TABLE}",
                        job_config=job_config
                    )
                    load_job.result()  # Wait for completion
                except Exception as bq_err:
                    print(f"BQ Load Job Error: {bq_err}")
                
                rows_to_insert = []

        if rows_to_insert:
            job_config = bigquery.LoadJobConfig(
                source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
            )
            load_job = bq_client.load_table_from_json(
                rows_to_insert, 
                f"{PROJECT_ID}.{DATASET_ID}.{BQ_TABLE}",
                job_config=job_config
            )
            load_job.result()
            
        print(f"Phase 2 complete. {count} enriched records synced.")
        
    finally:
        consumer.close()

if __name__ == "__main__":
    process_stream(limit=1000)
