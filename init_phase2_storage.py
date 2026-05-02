from google.cloud import bigquery
from google.cloud import bigtable
import os

# Configuration
GOOGLE_APPLICATION_CREDENTIALS = 'gcp-credentials.json'
os.environ['GOOGLE_APPLICATION_CREDENTIALS'] = GOOGLE_APPLICATION_CREDENTIALS
os.environ['BIGTABLE_EMULATOR_HOST'] = 'localhost:8086'

PROJECT_ID = 'tezadoctorat-493014'
DATASET_ID = 'thesis_dataset'
TABLE_ID = 'enriched_interactions'

def init_bigquery():
    client = bigquery.Client(project=PROJECT_ID)
    dataset_ref = client.dataset(DATASET_ID)
    
    schema = [
        bigquery.SchemaField("event_id", "STRING", mode="REQUIRED"),
        bigquery.SchemaField("client_id", "INTEGER", mode="REQUIRED"),
        bigquery.SchemaField("product_id", "INTEGER", mode="REQUIRED"),
        bigquery.SchemaField("event_type", "STRING"),
        bigquery.SchemaField("timestamp", "TIMESTAMP"),
        bigquery.SchemaField("device", "STRING"),
        bigquery.SchemaField("location_id", "INTEGER"),
        bigquery.SchemaField("emotion_joy", "FLOAT"),
        bigquery.SchemaField("emotion_sadness", "FLOAT"),
        bigquery.SchemaField("emotion_anger", "FLOAT"),
        bigquery.SchemaField("emotion_surprise", "FLOAT"),
        bigquery.SchemaField("emotion_disgust", "FLOAT"),
        bigquery.SchemaField("emotion_fear", "FLOAT"),
        bigquery.SchemaField("landmark_name", "STRING"),
        bigquery.SchemaField("lat", "FLOAT"),
        bigquery.SchemaField("lon", "FLOAT"),
    ]
    
    table_ref = dataset_ref.table(TABLE_ID)
    table = bigquery.Table(table_ref, schema=schema)
    
    try:
        client.delete_table(table_ref, not_found_ok=True)
        table = client.create_table(table)
        print(f"Created table {table.project}.{table.dataset_id}.{table.table_id}")
        
        # --- Create and populate locations table ---
        locations_schema = [
            bigquery.SchemaField("id", "INTEGER", mode="REQUIRED"),
            bigquery.SchemaField("lat", "FLOAT"),
            bigquery.SchemaField("lon", "FLOAT"),
            bigquery.SchemaField("name", "STRING"),
        ]
        loc_table_ref = dataset_ref.table("locations")
        loc_table = bigquery.Table(loc_table_ref, schema=locations_schema)
        client.delete_table(loc_table_ref, not_found_ok=True)
        loc_table = client.create_table(loc_table)
        print(f"Created table {loc_table.project}.{loc_table.dataset_id}.{loc_table.table_id}")
        
        # Insert landmarks via Load Job
        rows_to_insert = [
            {"id": 4783, "lat": 44.42, "lon": 26.12, "name": "Bucuresti Mall"},
            {"id": 1234, "lat": 46.77, "lon": 23.62, "name": "Cluj Iulius Mall"},
            {"id": 555, "lat": 47.15, "lon": 27.58, "name": "Iasi Palas Mall"},
            {"id": 10, "lat": 45.72, "lon": 21.21, "name": "Timisoara Shopping City"},
            {"id": 100, "lat": 44.17, "lon": 28.63, "name": "Constanta City Center"},
            {"id": 200, "lat": 45.66, "lon": 25.61, "name": "Brasov Coresi Mall"},
            {"id": 300, "lat": 45.79, "lon": 24.15, "name": "Sibiu Central Area"},
            {"id": 400, "lat": 45.43, "lon": 28.03, "name": "Galati Shopping City"},
            {"id": 500, "lat": 44.31, "lon": 23.82, "name": "Craiova Electroputere"},
            {"id": 600, "lat": 47.05, "lon": 21.94, "name": "Oradea Lotus Center"},
            {"id": 700, "lat": 46.18, "lon": 21.31, "name": "Arad Atrium Mall"},
            {"id": 800, "lat": 44.96, "lon": 26.01, "name": "Ploiesti Mall"}
        ]
        job_config = bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE
        )
        load_job = client.load_table_from_json(
            rows_to_insert, 
            loc_table_ref,
            job_config=job_config
        )
        load_job.result()
        print("Successfully populated 'locations' table using Load Job.")
            
    except Exception as e:
        print(f"BigQuery Init Error: {e}")

def init_bigtable():
    client = bigtable.Client(project=PROJECT_ID, admin=True)
    # In emulator, the instance doesn't need to be created formally
    instance = client.instance("thesis-instance")
    
    table = instance.table("sessions")
    if table.exists():
        table.delete()
    
    table.create()
    
    cf_id_session = "session_data"
    cf_id_prefs = "user_prefs"
    
    table.column_family(cf_id_session).create()
    table.column_family(cf_id_prefs).create()
    
    print(f"Created Bigtable {table.table_id} with column families: {cf_id_session}, {cf_id_prefs}")

if __name__ == "__main__":
    init_bigquery()
    init_bigtable()
