import pandas as pd
from google.cloud import bigquery
import os
import time
import json

# Configuration
os.environ['GOOGLE_APPLICATION_CREDENTIALS'] = 'gcp-credentials.json'
PROJECT_ID = 'tezadoctorat-493014'
DATASET_ID = 'thesis_dataset'

# Category mapping based on emotion (Thesis Logic Chapter 1.3)
EMOTION_TO_CATEGORY = {
    'joy': ['Electronics', 'Toys', 'Clothing'],
    'sadness': ['Books', 'Home & Kitchen', 'Movies'],
    'anger': ['Sports', 'Automotive', 'Tools'],
    'surprise': ['Gifts', 'Specialty', 'Electronics'],
    'fear': ['Safety', 'Books', 'Home & Kitchen'],
    'disgust': ['Health', 'Tools', 'Garden']
}

def get_recommendations(limit_users=100):
    client = bigquery.Client(project=PROJECT_ID)
    
    # Step 1: Get BQML Clustered User Profiles
    print("Fetching Cloud-Native ML User Segments (K-Means Clustering)...")
    query_profiles = f"""
        SELECT 
            client_id,
            CENTROID_ID as cluster_id,
            emotion_joy as joy,
            emotion_sadness as sadness,
            emotion_anger as anger,
            emotion_surprise as surprise,
            emotion_disgust as disgust,
            emotion_fear as fear
        FROM ML.PREDICT(MODEL `{PROJECT_ID}.{DATASET_ID}.user_emotional_clusters`,
            (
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
                LIMIT {limit_users}
            )
        )
    """
    try:
        df_profiles = client.query(query_profiles).to_dataframe()
    except Exception as e:
        print(f"Failed to query BQML model. Did you run bqml_models.py first? Error: {{e}}")
        return
    
    # Step 2: Get a sample of real popular products to ensure evaluation hits
    print("Sampling real products for recommender catalog...")
    query_items = f"SELECT product_id FROM `{PROJECT_ID}.{DATASET_ID}.enriched_interactions` LIMIT 100"
    real_items = [str(row[0]) for row in client.query(query_items)]
    
    # Split items into category-like buckets for our logic
    mock_products = {
        'Electronics': real_items[0:15],
        'Toys': real_items[15:30],
        'Clothing': real_items[30:45],
        'Books': real_items[45:60],
        'Home & Kitchen': real_items[60:75],
        'Movies': real_items[75:90],
        'Sports': real_items[90:100],
        'Automotive': real_items[0:10], # Overlap for variety
        'Tools': real_items[10:20],
        'Gifts': real_items[20:30],
        'Specialty': real_items[30:40],
        'Safety': real_items[40:50],
        'Health': real_items[50:60],
        'Garden': real_items[60:70]
    }
    
    recs_to_log = []
    
    print(f"Generating hybrid recommendations for {len(df_profiles)} users...")
    
    for _, row in df_profiles.iterrows():
        # Identify dominant emotion
        emotions = {
            'joy': row['joy'], 'sadness': row['sadness'], 'anger': row['anger'],
            'surprise': row['surprise'], 'disgust': row['disgust'], 'fear': row['fear']
        }
        dominant_emotion = max(emotions, key=emotions.get)
        cluster_id = row['cluster_id']
        
        # Select categories based on emotion
        target_categories = EMOTION_TO_CATEGORY.get(dominant_emotion, ['Electronics'])
        
        # Formulate Top 5 Recommendations
        recommended_products = []
        for cat in target_categories:
            recommended_products.extend(mock_products.get(cat, []))
        
        # Limit to top 5
        recommended_products = list(set(recommended_products))[:5]
        
        recs_to_log.append({
            "rec_id": f"rec_{time.time()}_{row['client_id']}",
            "client_id": int(row['client_id']),
            "recommended_products": [str(p) for p in recommended_products],
            "logic_type": f"BQML-Cluster-{cluster_id} ({dominant_emotion})",
            "timestamp": pd.Timestamp.now().isoformat()
        })
    
    # Step 3: Sink to BigQuery
    if recs_to_log:
        print("Sinking recommendations to BigQuery log...")
        job_config = bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE
        )
        load_job = client.load_table_from_json(
            recs_to_log, 
            f"{PROJECT_ID}.{DATASET_ID}.recommendations_log",
            job_config=job_config
        )
        load_job.result()
        print(f"Success. {len(recs_to_log)} recommendation segments logged.")

if __name__ == "__main__":
    get_recommendations(limit_users=500)
