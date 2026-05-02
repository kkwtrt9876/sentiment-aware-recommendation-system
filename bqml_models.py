from google.cloud import bigquery
import os

# Configuration
os.environ['GOOGLE_APPLICATION_CREDENTIALS'] = 'gcp-credentials.json'
PROJECT_ID = 'tezadoctorat-493014'
DATASET_ID = 'thesis_dataset'

def train_bqml_model():
    client = bigquery.Client(project=PROJECT_ID)
    model_name = f"`{PROJECT_ID}.{DATASET_ID}.user_emotional_clusters`"
    
    print(f"Submitting BigQuery ML Training Job for {model_name}...")
    
    query = f"""
        CREATE OR REPLACE MODEL {model_name}
        OPTIONS(
            model_type='kmeans',
            num_clusters=6,
            standardize_features=TRUE
        ) AS
        SELECT 
            client_id, 
            AVG(emotion_joy) as emotion_joy, 
            AVG(emotion_sadness) as emotion_sadness, 
            AVG(emotion_anger) as emotion_anger, 
            AVG(emotion_surprise) as emotion_surprise, 
            AVG(emotion_disgust) as emotion_disgust, 
            AVG(emotion_fear) as emotion_fear
        FROM `{PROJECT_ID}.{DATASET_ID}.enriched_interactions`
        GROUP BY client_id
    """
    
    try:
        job = client.query(query)
        job.result()  # Wait for the job to complete
        print("BQML K-Means Clustering Model successfully trained!")
    except Exception as e:
        print(f"Error training BQML Model: {e}")

if __name__ == "__main__":
    train_bqml_model()
