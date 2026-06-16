import streamlit as st
import pandas as pd
import plotly.express as px
import numpy as np
from kafka import KafkaConsumer
import json

# Set page config
st.set_page_config(
    page_title="Global Radiation Monitor",
    page_icon="🌍",
    layout="wide"
)

# Title
st.title("Global Radiation Monitor Dashboard")

# Sidebar
st.sidebar.header("Dashboard Controls")
update_interval = st.sidebar.slider("Update Interval (seconds)", 1, 60, 5)

@st.cache_data
def load_data():
    try:
        # Initialize Kafka consumer
        consumer = KafkaConsumer(
            'radiation-stream',
            bootstrap_servers=['localhost:9092'],
            auto_offset_reset='latest',
            enable_auto_commit=True,
            value_deserializer=lambda x: json.loads(x.decode('utf-8'))
        )
        
        # Collect messages
        messages = []
        for _ in range(100):  # Collect last 100 messages
            msg = next(consumer)
            messages.append(msg.value)
        
        df = pd.DataFrame(messages)
        # Convert columns to numeric
        df['Latitude'] = pd.to_numeric(df['Latitude'], errors='coerce')
        df['Longitude'] = pd.to_numeric(df['Longitude'], errors='coerce')
        df['Value'] = pd.to_numeric(df['Value'], errors='coerce')
        # Optionally drop rows where conversion failed
        df = df.dropna(subset=['Latitude', 'Longitude', 'Value'])
        return df
    except Exception as e:
        # Fallback to sample data if Kafka is not available
        return pd.DataFrame({
            'Latitude': np.random.uniform(-90, 90, 100),
            'Longitude': np.random.uniform(-180, 180, 100),
            'Value': np.random.uniform(0, 100, 100),
            'continent': np.random.choice(['Asia', 'Europe', 'North America', 'South America', 'Africa', 'Oceania'], 100)
        })

# Load data
df = load_data()

# Create world map
fig = px.scatter_mapbox(df, 
    lat='Latitude', 
    lon='Longitude',
    color='Value',
    size='Value',
    hover_data=['continent', 'Value'],
    color_continuous_scale='Viridis',
    zoom=1,
    title='Global Radiation Levels'
)

fig.update_layout(
    mapbox_style="carto-positron",
    margin={"r":0,"t":0,"l":0,"b":0}
)

# Display map
st.plotly_chart(fig, use_container_width=True)

# Add metrics by continent
st.subheader("Radiation Levels by Continent")
cols = st.columns(3)

continents = df['continent'].unique()
for idx, continent in enumerate(continents):
    continent_data = df[df['continent'] == continent]
    with cols[idx % 3]:
        st.metric(
            label=continent,
            value=f"{continent_data['Value'].mean():.2f}",
            delta=f"{continent_data['Value'].std():.2f} σ"
        )

# Add detailed data view
with st.expander("View Raw Data"):
    st.dataframe(df)

# Add summary statistics
st.sidebar.subheader("Summary Statistics")
st.sidebar.write(df['Value'].describe())

def get_latest_message():
    consumer = KafkaConsumer(
        'radiation-stream',
        bootstrap_servers='localhost:9092',
        auto_offset_reset='latest',
        value_deserializer=lambda m: json.loads(m.decode('utf-8')),
        consumer_timeout_ms=1000
    )
    latest = None
    for msg in consumer:
        latest = msg.value
    consumer.close()
    return latest if latest is not None else "No data"

st.title("Streamlit Dashboard")
st.write("Latest Processed Data from Kafka:")

if st.button("Refresh"):
    latest_data = get_latest_message()
    st.json(latest_data)
