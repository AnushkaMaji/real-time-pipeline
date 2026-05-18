# Real-Time Data Pipeline with Monitoring Dashboard

A production-style real-time data pipeline that streams fake bank transactions through Apache Kafka, monitors metrics with Prometheus, and visualizes everything in a live Grafana dashboard.

## Stack

- **Apache Kafka** — real-time event streaming
- **Python** — transaction producer and consumer
- **Prometheus** — metrics collection and storage
- **Grafana** — live monitoring dashboard
- **Docker** — fully containerized setup

## Dashboard Screenshots

![Dashboard Overview](screenshots/Screenshot 2026-05-18 101131.png)
![Dashboard Panels](screenshots/Screenshot 2026-05-18 101200.png)

## Architecture
Producer → Kafka Topic → Consumer → Prometheus → Grafana

## Dashboard Panels

- Total Transactions Processed
- Total Fraud Detected
- Fraud Rate %
- Transaction Rate Over Time
- Fraud Detected Over Time
- Transaction Amount Distribution

## How to Run

**1. Start all services**
```bash
docker-compose up -d
```

**2. Start the consumer**
```bash
python3 consumer/consumer.py
```

**3. Start the producer**
```bash
python3 producer/producer.py
```

**4. Open dashboards**
- Prometheus: http://localhost:9090
- Grafana: http://localhost:3000 (login: admin / admin)
- Metrics endpoint: http://localhost:8001

## Project Structure
real-time-pipeline/
├── producer/
│   └── producer.py           # Generates fake bank transactions
├── consumer/
│   └── consumer.py           # Reads from Kafka, exposes Prometheus metrics
├── prometheus/
│   └── prometheus.yml        # Prometheus scrape configuration
└── docker-compose.yml        # Defines all services

## Features

- Generates realistic fake bank transactions with merchant, location, amount, and card type
- Flags transactions over $1800 or randomly selected 2% as fraudulent
- Exposes live Prometheus metrics at port 8001
- Grafana dashboard updates in real time every 5 seconds

## Author

Anushka Maji — MS Computer Engineering, ASU  
GitHub: https://github.com/AnushkaMaji