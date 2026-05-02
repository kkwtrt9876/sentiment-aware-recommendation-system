import subprocess
import time
import os
import sys

def run_command(command, description, capture_output=False):
    print(f"\n[🚀] {description}...")
    try:
        if capture_output:
            result = subprocess.run(command, shell=True, check=True, capture_output=True, text=True)
            return result.stdout
        else:
            subprocess.run(command, shell=True, check=True)
    except subprocess.CalledProcessError as e:
        print(f"[❌] Error during {description}: {e}")
        sys.exit(1)

def launch_background(command, description):
    print(f"[📡] Launching {description} in a new window...")
    # 'start' command on Windows opens a new terminal window
    full_cmd = f'start "{description}" cmd /k "{command}"'
    os.system(full_cmd)

def main():
    print("="*60)
    print("🎓 THESIS LIVE DEMO AUTOMATOR: Cloud-Native Recommendation System")
    print("="*60)

    # 1. Start Infrastructure
    run_command("docker-compose up -d", "Starting Kafka and Bigtable (Docker)")

    # 2. Initialize Storage
    run_command("python init_phase2_storage.py", "Initializing BigQuery and Bigtable Schemas")

    # 3. Launch Ingestion & Processing in background windows
    launch_background("python data_producer.py", "Data Ingestion (Producer)")
    launch_background("python data_processor.py", "Data Processing & Enrichment")

    # 4. Wait for data to accumulate
    wait_time = 45
    print(f"\n[⏳] Waiting {wait_time} seconds for data to reach BigQuery...")
    for i in range(wait_time, 0, -1):
        print(f"Time remaining: {i}s ", end="\r")
        time.sleep(1)
    print("\n[✅] Data threshold reached.")

    # 5. Train Cloud-Native AI
    run_command("python bqml_models.py", "Training BigQuery ML (K-Means Clustering)")

    # 6. Generate Recommendations
    run_command("python recommender.py", "Generating AI-Based Recommendations")

    # 7. Final Step: Dashboard
    print("\n" + "="*60)
    print("🎉 SYSTEM READY! Launching the Dashboard now...")
    print("="*60)
    run_command("python -m streamlit run dashboard.py", "Launching Serving Dashboard")

if __name__ == "__main__":
    main()
