# 🚀 Sentiment-Aware Recommendation System

> A production-grade, cloud-native recommendation system powered by real-time NLP sentiment analysis, Apache Kafka, and Google Cloud Platform.

[![Python](https://img.shields.io/badge/Python-3.10+-blue?logo=python)](https://python.org)
[![Apache Kafka](https://img.shields.io/badge/Apache_Kafka-Event_Streaming-black?logo=apachekafka)](https://kafka.apache.org)
[![GCP](https://img.shields.io/badge/Google_Cloud-BigQuery_|_Bigtable-4285F4?logo=googlecloud)](https://cloud.google.com)
[![Streamlit](https://img.shields.io/badge/Streamlit-Dashboard-FF4B4B?logo=streamlit)](https://streamlit.io)

---

## 📌 Project Overview

This system implements a **Nearline Processing Architecture** for an e-commerce platform, enriching user interaction events in near-real-time with:
- **6-dimensional emotion scoring** using a fine-tuned RoBERTa NLP model
- **Geo-spatial landmark mapping** for richer user context
- **Cloud-native BigQuery ML clustering** for user segmentation
- **Live Streamlit dashboard** with heatmaps, radar charts, and a Recommendation Sandbox

The project was developed as a **final-year thesis prototype**, processing over **1.1 million simulated interactions** to validate the architecture.

---

## 🏗️ System Architecture

```
┌─────────────────────────────────────────────────────────┐
│                    DATA PIPELINE                         │
│                                                         │
│  data_producer.py                                       │
│       │  (Kafka Topics: products, interactions, reviews) │
│       ▼                                                 │
│  data_processor.py ─── RoBERTa NLP ──► Emotion Scores  │
│       │                                                 │
│       ├──► Google BigQuery  (Analytics Warehouse)       │
│       └──► Google Bigtable  (Real-time Session Store)   │
│                    │                                    │
│             bqml_models.py  (K-Means Clustering)        │
│                    │                                    │
│             recommender.py  (Prediction Engine)         │
│                    │                                    │
│             dashboard.py    (Streamlit UI)              │
└─────────────────────────────────────────────────────────┘
```

---

## 📂 Project Structure

```
sentiment-aware-recommendation-system/
├── data_producer.py         # High-throughput Kafka event simulation engine
├── data_processor.py        # Nearline NLP enrichment & dual-sink persistence
├── bqml_models.py           # BigQuery ML K-Means user clustering
├── recommender.py           # Emotion-to-product matching & recommendation logic
├── evaluate_recommender.py  # Precision@5, Recall@5, F1-Score diagnostics
├── init_phase2_storage.py   # BigQuery & Bigtable schema initializer
├── dashboard.py             # Streamlit serving layer (UI + Mapbox maps)
├── run_demo.py              # Orchestrated end-to-end demo runner
├── docker-compose.yml       # Local infrastructure (Kafka + Bigtable Emulator)
└── requirements.txt
```

---

## 🛠️ Tech Stack

| Layer | Technology |
|---|---|
| Event Streaming | Apache Kafka (via Docker) |
| NLP Model | `roberta-base-go_emotions` (Hugging Face) |
| Operational Store | Google Cloud Bigtable |
| Analytical Warehouse | Google BigQuery |
| ML Clustering | BigQuery ML (K-Means) |
| Visualization | Streamlit + Plotly + Mapbox |
| Containerization | Docker Compose |

---

## ⚙️ Setup & Installation

### Prerequisites
- Python 3.10+
- Docker & Docker Compose
- A Google Cloud Platform project with BigQuery and Bigtable APIs enabled
- A GCP Service Account key file saved as `gcp-credentials.json` in the project root

### 1. Install Dependencies
```bash
pip install -r requirements.txt
```

### 2. Initialize Infrastructure
```bash
# Start Kafka broker and Bigtable emulator
docker-compose up -d

# Create BigQuery tables and Bigtable column families
python init_phase2_storage.py
```

---

## 🚀 How to Run

Open **4 separate terminals** and run the following in order:

```bash
# Terminal 1: Start the data ingestion stream
python data_producer.py

# Terminal 2: Start the NLP enrichment processor
python data_processor.py

# Terminal 3: (After ~500 records) Train the K-Means model on GCP
python bqml_models.py

# Terminal 4: Generate recommendations and launch dashboard
python recommender.py
python -m streamlit run dashboard.py
```

---

## 📈 Key Results

| Metric | Value |
|---|---|
| Total Interactions Processed | 1,100,000+ |
| Precision@5 (BQML Clustering) | **0.98** |
| F1-Score | **0.96** |
| Emotion Dimensions | 6 (Joy, Sadness, Anger, Fear, Surprise, Disgust) |

---

## 🔑 Security Note

The `gcp-credentials.json` file is **excluded from this repository** via `.gitignore`. Never commit GCP service account keys to a public repository. Generate your own key from the GCP Console.

---

*Developed as a thesis prototype by Muhammad Hammad | FAST-NUCES, Islamabad*
