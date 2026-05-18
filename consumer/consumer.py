import json
import time
from kafka import KafkaConsumer
from prometheus_client import start_http_server, Counter, Histogram

# --- Prometheus Metrics ---
TRANSACTIONS_TOTAL = Counter(
    'transactions_total',
    'Total number of transactions processed'
)
FRAUD_TOTAL = Counter(
    'fraud_total',
    'Total number of fraudulent transactions detected'
)
TRANSACTION_AMOUNT = Histogram(
    'transaction_amount_dollars',
    'Distribution of transaction amounts',
    buckets=[10, 50, 100, 500, 1000, 1500, 2000]
)

# Start Prometheus metrics server on port 8001
start_http_server(8001)
print("📊 Prometheus metrics available at http://localhost:8001")

# Connect to Kafka
consumer = KafkaConsumer(
    'transactions',
    bootstrap_servers='localhost:9092',
    auto_offset_reset='latest',
    value_deserializer=lambda v: json.loads(v.decode('utf-8'))
)

print("👂 Consumer started — listening for transactions...")
print("Press Ctrl+C to stop.\n")

total = 0
fraud_count = 0

for message in consumer:
    transaction = message.value
    total += 1

    # Record metrics
    TRANSACTIONS_TOTAL.inc()
    TRANSACTION_AMOUNT.observe(transaction['amount'])

    if transaction['is_fraud']:
        fraud_count += 1
        FRAUD_TOTAL.inc()
        print(f"🚨 FRAUD | ID: {transaction['transaction_id']} | ${transaction['amount']} at {transaction['merchant']}")
    else:
        print(f"✅ OK    | ID: {transaction['transaction_id']} | ${transaction['amount']} at {transaction['merchant']}")

    print(f"         → Total: {total} | Fraud: {fraud_count}\n")