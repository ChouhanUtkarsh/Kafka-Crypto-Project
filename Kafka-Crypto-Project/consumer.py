import json
from kafka import KafkaConsumer

# 1. Initialize the Consumer
# - 'crypto_prices': The specific topic we want to listen to.
# - bootstrap_servers: Tells the consumer where the Kafka server is.
# - auto_offset_reset='earliest': If this script crashes and restarts, it reads from where it left off (or the beginning).
# - group_id: Vital for scalability. Kafka remembers which messages this "group" has already seen.
consumer = KafkaConsumer(
    'crypto_prices',
    bootstrap_servers=['localhost:9092'],
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    group_id='my-crypto-group',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

print("🎧 Listening for crypto data...")

# 2. The Loop (Real-time processing)
# This loop blocks and waits. It only runs when a new message arrives.
try:
    for message in consumer:
        # message.value is the actual data (the dictionary sent by the producer)
        data = message.value
        
        # Safe extraction (in case one currency is missing)
        btc_price = data.get('bitcoin', {}).get('usd', 'N/A')
        eth_price = data.get('ethereum', {}).get('usd', 'N/A')
        
        # 3. "Processing" - Formatting the output
        # In a real job, you would save this to a Database (Postgres) or Data Lake (S3) here.
        print(f"------------ New Data Point ------------")
        print(f"💰 Bitcoin:  ${btc_price}")
        print(f"💎 Ethereum: ${eth_price}")
        print(f"----------------------------------------\n")

except KeyboardInterrupt:
    print("Stopping Consumer...")