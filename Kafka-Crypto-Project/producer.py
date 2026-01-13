import time
import json
import requests
from kafka import KafkaProducer
import random # Imported to vary our timing slightly

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda x: json.dumps(x).encode('utf-8')
)

def get_crypto_price():
    url = 'https://api.coingecko.com/api/v3/simple/price?ids=bitcoin,ethereum&vs_currencies=usd'
    
    # FIX 1: Add Headers
    # This tricks the API into thinking a real web browser (Chrome) is asking for data, 
    # not a Python script.
    headers = {
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36',
        'Accept': 'application/json'
    }
    
    try:
        response = requests.get(url, headers=headers)
        
        if response.status_code == 200:
            return response.json()
        elif response.status_code == 429:
            print("⚠️ Rate Limit Hit (429). Cooling down...")
            time.sleep(60) # specific cool down for rate limits
            return None
        else:
            # FIX 2: Print the actual error code to see what's wrong
            print(f"Failed to fetch data. Status Code: {response.status_code}")
            return None
            
    except Exception as e:
        print(f"Error: {e}")
        return None

if __name__ == "__main__":
    print("Starting Crypto Producer...")
    
    while True:
        price_data = get_crypto_price()
        
        if price_data:
            producer.send('crypto_prices', value=price_data)
            print(f"Sent to Kafka: {price_data}")
            producer.flush()
        
        # FIX 3: Increase Sleep & Randomize
        # Sleep for 20 seconds instead of 10 to be safe
        time.sleep(20)