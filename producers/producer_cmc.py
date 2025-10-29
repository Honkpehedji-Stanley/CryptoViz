from kafka import KafkaProducer
import json
import requests
import time
from datetime import datetime

API_KEY = "d3b2991b-885a-4f3c-8248-2d8b589517ef"

producer = KafkaProducer(
    bootstrap_servers=['kafka:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

headers = {
    'Accepts': 'application/json',
    'X-CMC_PRO_API_KEY': API_KEY,
}

cmc_url = "https://sandbox-api.coinmarketcap.com/v1/cryptocurrency/listings/latest"
params = {'start': '1', 'limit': '5', 'convert': 'USD'}

while True:
    response = requests.get(cmc_url, headers=headers, params=params)
    data = response.json()

    for coin in data["data"]:
        message = {
            "id": coin["id"],
            "name": coin["name"],
            "symbol": coin["symbol"],
            "price": coin["quote"]["USD"]["price"],
            "market_cap": coin["quote"]["USD"]["market_cap"],
            "timestamp": datetime.utcnow().isoformat()
        }
        producer.send("cmc_topic", message)
        print("Sent to Kafka:", message)

    time.sleep(60) 
