# 📈 Real-Time Cryptocurrency Data Pipeline

A scalable data streaming pipeline that ingests real-time Bitcoin and Ethereum prices using **Apache Kafka**, **Docker**, and **Python**.

## 🏗 Architecture
**CoinGecko API** (Source) $\rightarrow$ **Producer** (Python) $\rightarrow$ **Kafka Broker** (Docker) $\rightarrow$ **Consumer** (Python)

## 🛠 Tech Stack
* **Language:** Python 3.9+
* **Streaming:** Apache Kafka, Zookeeper
* **Containerization:** Docker, Docker Compose
* **Visualization:** Kafdrop (Web UI)
* **Libraries:** `kafka-python`, `requests`

## 🚀 How to Run

### 1. Prerequisites
* Docker Desktop installed and running
* Python installed

### 2. Start Infrastructure
Run the Kafka cluster using Docker Compose:
```bash
docker-compose up -d

Wait 30 seconds for the containers to initialize.

3. Start the Producer (Ingestion)
This script fetches live data from the CoinGecko API and pushes it to the Kafka topic crypto_prices.

Bash

python producer.py
4. Start the Consumer (Processing)
Open a new terminal. This script listens to the stream and processes the data in real-time.

Bash

python consumer.py
5. Monitor via UI
Open your browser and go to http://localhost:9000 to view the Kafdrop dashboard and inspect messages.