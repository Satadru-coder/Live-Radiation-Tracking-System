# Global Radiation Monitor

Real-time, scalable pipeline for ingesting, processing and visualizing global radiation sensor data from the Safecast dataset.

## Architecture

```
Producer -> Kafka -> Flink -> Dashboard
```

## Components

### 1. Data Producer
- Reads radiation data from CSV files
- Maps data points to continents
- Publishes to Kafka topics with geographical partitioning
- Enriches data with country and city information

### 2. Stream Processing
- Apache Kafka for message streaming
- Apache Flink for real-time data processing
- Geographical data aggregation
- Event time processing with watermarks

### 3. Visualization Dashboard
- Interactive world map visualization
- Real-time radiation level updates
- Continent-wise metrics
- Hover capabilities for detailed information
- Built with Streamlit and Plotly

## Setup Instructions

1. Create conda environment:
```bash
conda env create -f environment.yml
conda activate radiation-cpu
```

2. Start the infrastructure:
```bash
docker-compose up -d
```

3. Run the producer:
```bash
cd producer
python continent_producer.py
```

4. Launch the dashboard:
```bash
cd frontend/app
streamlit run dashboard.py
```

## Requirements
- Python 3.10+
- Docker & Docker Compose
- Conda (for environment management)
- Kafka
- Apache Flink
- Streamlit

## Features
- Real-time data streaming
- Geographical data mapping
- Interactive visualizations
- Continent-based data aggregation
- Scalable architecture

## License
MIT License 
