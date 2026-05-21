# TP4 - Real-time Banking Fraud Detection

## Project
Banking fraud detection system processing 1000+ transactions/second using Kafka, Spark Streaming, and Jupyter.

## Services
- Kafka Broker (port 9092)
- Kafka UI (port 8080)
- Spark Master (port 7077, webui 8081)
- Spark Workers (3 nodes)
- Jupyter Lab (port 8888)
- Transaction Generator

## Run
```bash
docker compose up -d
docker compose logs -f generator
docker compose exec spark-master spark-submit /opt/spark/conf/streaming_processor.py