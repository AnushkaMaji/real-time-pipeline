import json
import time
import random
from datetime import datetime
from kafka import KafkaProducer

# Connect to Kafka
producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# Lists to randomly pick from
merchants = ['Amazon', 'Walmart', 'Target', 'Starbucks', 'Shell', 'Netflix', 'Uber', 'McDonald\'s']
locations = ['New York', 'Los Angeles', 'Chicago', 'Houston', 'Phoenix', 'Philadelphia']
card_types = ['Visa', 'Mastercard', 'Amex']

def generate_transaction():
    """Generate a fake bank transaction."""
    amount = round(random.uniform(1.0, 2000.0), 2)
    is_fraud = 1 if amount > 1800 or random.random() < 0.02 else 0

    return {
        'transaction_id': f'TXN{random.randint(100000, 999999)}',
        'timestamp': datetime.now().isoformat(),
        'amount': amount,
        'merchant': random.choice(merchants),
        'location': random.choice(locations),
        'card_type': random.choice(card_types),
        'is_fraud': is_fraud
    }

print("🚀 Producer started — sending transactions to Kafka...")
print("Press Ctrl+C to stop.\n")

count = 0
while True:
    transaction = generate_transaction()
    producer.send('transactions', value=transaction)
    count += 1

    fraud_flag = "🚨 FRAUD" if transaction['is_fraud'] else "✅ OK"
    print(f"[{count}] {fraud_flag} | ${transaction['amount']} at {transaction['merchant']} | {transaction['location']}")

    time.sleep(1)