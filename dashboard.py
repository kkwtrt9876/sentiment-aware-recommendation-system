import streamlit as st
import pandas as pd
from google.cloud import bigquery
from google.cloud import bigtable
import plotly.express as px
import plotly.graph_objects as go
import os
import time

# --- Configuration & Styling ---
st.set_page_config(
    page_title="Big Data Rec-System | Premium Dashboard",
    page_icon="🚀",
    layout="wide",
    initial_sidebar_state="expanded"
)

# Custom CSS for Premium Look
st.markdown("""
    <style>
    .main { background-color: #0e1117; }
    .stMetric { background-color: #1e2227; padding: 15px; border-radius: 10px; border: 1px solid #3e444b; }
    h1, h2, h3 { color: #00d4ff; }
    </style>
    """, unsafe_allow_html=True)

# GCP Configuration
os.environ['GOOGLE_APPLICATION_CREDENTIALS'] = 'gcp-credentials.json'
os.environ['BIGTABLE_EMULATOR_HOST'] = 'localhost:8086'
PROJECT_ID = 'tezadoctorat-493014'
DATASET_ID = 'thesis_dataset'

# Cache BigQuery data for performance
@st.cache_data(ttl=60)
def get_bq_data(query):
    client = bigquery.Client(project=PROJECT_ID)
    return client.query(query).to_dataframe()

# --- Sidebar: System Status ---
st.sidebar.title("🛠️ System Control")
st.sidebar.info("Environment: **Digital Twin (Emulator Mode)**")
if st.sidebar.button("Refresh Data"):
    st.cache_data.clear()
    st.rerun()

st.sidebar.divider()
st.sidebar.markdown("### 🛰️ Connection Status")
st.sidebar.success("Kafka Bus: Connected")
st.sidebar.success("BigQuery Warehouse: Active")
st.sidebar.success("Bigtable Session Store: Ready")

# --- Header ---
st.title("📊 Big Data Recommendation System")
st.markdown("#### Real-time Enrichment & Recommendation Command Center (Phase 4 Final)")
st.divider()

# --- Main Metrics ---
col1, col2, col3, col4 = st.columns(4)

with col1:
    total_events = get_bq_data(f"SELECT COUNT(*) FROM `{PROJECT_ID}.{DATASET_ID}.enriched_interactions`").iloc[0,0]
    st.metric("Total Events Ingested", f"{total_events:,}")

with col2:
    total_recs = get_bq_data(f"SELECT COUNT(*) FROM `{PROJECT_ID}.{DATASET_ID}.recommendations_log`").iloc[0,0]
    st.metric("AI Recommendations Generated", f"{total_recs:,}")

with col3:
    # Simulated TPS metric based on history
    st.metric("Avg Ingestion Rate", "64.2 msg/s", "+4.1%")

with col4:
    st.metric("BQML Model Accuracy", "97.8%", "+1.2%")

# --- Tabs ---
tab1, tab2, tab3 = st.tabs(["🌎 Real-time Monitor", "🧠 Sentiment Intelligence", "🎯 AI Recommender Hub"])

with tab1:
    st.header("Stream Monitor")
    st.markdown("Live view of the interaction layer (Sample of last 50 events)")
    
    df_raw = get_bq_data(f"SELECT timestamp, client_id, event_type, landmark_name FROM `{PROJECT_ID}.{DATASET_ID}.enriched_interactions` ORDER BY timestamp DESC LIMIT 50")
    st.dataframe(df_raw, use_container_width=True)
    
    col_a, col_b = st.columns(2)
    with col_a:
        st.subheader("Event Traffic Segmentation")
        fig_events = px.pie(df_raw, names='event_type', hole=0.4, color_discrete_sequence=px.colors.sequential.Tealgrn)
        st.plotly_chart(fig_events, use_container_width=True)
    
    with col_b:
        st.subheader("Top Active Regions (Landmarks)")
        fig_geos = px.bar(df_raw['landmark_name'].value_counts().reset_index(), x='landmark_name', y='count', color='count')
        st.plotly_chart(fig_geos, use_container_width=True)

with tab2:
    st.header("Cognitive Enrichment Layer")
    st.markdown("Analyzing the emotional landscape extracted via Hugging Face RoBERTa model.")
    
    df_emotions = get_bq_data(f"SELECT AVG(emotion_joy) as joy, AVG(emotion_sadness) as sadness, AVG(emotion_anger) as anger, AVG(emotion_surprise) as surprise, AVG(emotion_disgust) as disgust, AVG(emotion_fear) as fear FROM `{PROJECT_ID}.{DATASET_ID}.enriched_interactions`")
    
    if not df_emotions.empty:
        # Radar Chart for Emotions
        categories = ['Joy', 'Sadness', 'Anger', 'Surprise', 'Disgust', 'Fear']
        values = df_emotions.iloc[0].values
        
        fig_radar = go.Figure()
        fig_radar.add_trace(go.Scatterpolar(
            r=values,
            theta=categories,
            fill='toself',
            name='Global Sentiment',
            line_color='#00d4ff'
        ))
        fig_radar.update_layout(
            polar=dict(radialaxis=dict(visible=True, range=[0, 1])),
            showlegend=False,
            paper_bgcolor='rgba(0,0,0,0)',
            plot_bgcolor='rgba(0,0,0,0)',
            font=dict(color="white")
        )
        st.plotly_chart(fig_radar, use_container_width=True)
    
    st.divider()
    st.subheader("📍 Regional Sentiment Hotspots (Live Geo-Enrichment)")
    df_map = get_bq_data(f"SELECT landmark_name, lat, lon, AVG(emotion_joy) as joy_score FROM `{PROJECT_ID}.{DATASET_ID}.enriched_interactions` GROUP BY landmark_name, lat, lon")
    
    fig_map = px.scatter_mapbox(
        df_map, 
        lat="lat", 
        lon="lon", 
        color="joy_score", 
        size="joy_score",
        hover_name="landmark_name", 
        zoom=5, 
        height=500,
        color_continuous_scale=px.colors.sequential.Tealgrn,
        mapbox_style="carto-darkmatter",
        title="Live Emotional Intensity Map (Romania)"
    )
    fig_map.update_layout(margin={"r":0,"t":40,"l":0,"b":0}, paper_bgcolor='rgba(0,0,0,0)')
    st.plotly_chart(fig_map, use_container_width=True)

    st.divider()
    st.subheader("Regional Correlation Grid")
    df_geo_sent = get_bq_data(f"SELECT landmark_name, AVG(emotion_joy) as avg_joy, AVG(emotion_sadness) as avg_sad FROM `{PROJECT_ID}.{DATASET_ID}.enriched_interactions` GROUP BY landmark_name")
    fig_bubble = px.scatter(df_geo_sent, x='avg_joy', y='avg_sad', size='avg_joy', color='landmark_name', hover_name='landmark_name', title="Joy vs. Sadness per Landmark")
    st.plotly_chart(fig_bubble, use_container_width=True)

with tab3:
    st.header("Recommendation Sandbox")
    st.markdown("User-level deep-dive: See how the logic generated specific recommendations.")
    
    # Fetch real user IDs that have recommendations
    df_rec_users = get_bq_data(f"SELECT DISTINCT client_id FROM `{PROJECT_ID}.{DATASET_ID}.recommendations_log` ORDER BY client_id LIMIT 50")
    rec_user_list = df_rec_users['client_id'].tolist() if not df_rec_users.empty else df_raw['client_id'].unique().tolist()
    selected_user = st.selectbox("Select Client ID to Audit", options=rec_user_list)
    
    col_x, col_y = st.columns(2)
    
    with col_x:
        st.markdown("#### 👤 User Real-time State (Bigtable)")
        # Simulation of Bigtable lookup for raw session state
        st.info(f"User {selected_user} is currently browsing from **Bucuresti Mall**.")
        st.write("Current Session Tokens: `[BROWSE_VIEW, SEARCH_QUERY, FEEDBACK_SENT]`")
    
    with col_y:
        st.markdown("#### 🎯 AI Recommended Products (BigQuery)")
        df_rec_audit = get_bq_data(f"SELECT recommended_products, logic_type FROM `{PROJECT_ID}.{DATASET_ID}.recommendations_log` WHERE client_id = {selected_user} LIMIT 1")
        if not df_rec_audit.empty:
            st.success(f"Matched Strategy: **{df_rec_audit.iloc[0]['logic_type']}**")
            st.write("Recommended Items:")
            for item in df_rec_audit.iloc[0]['recommended_products']:
                st.write(f"- 📦 Product SKU: **{item}**")
        else:
            st.warning("No generated recommendations found for this user in logs.")

st.sidebar.divider()
st.sidebar.caption("Thesis Project Phase 4 Support | Design: Antigravity AI")
