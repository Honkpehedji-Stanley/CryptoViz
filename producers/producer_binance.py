from kafka import KafkaProducer
import json
import requests
import time

producer = KafkaProducer(
    bootstrap_servers=['kafka:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

binance_url = "https://api.binance.com/api/v3/klines"
params = {"symbol": "BTCUSDT", "interval": "1m", "limit": 1}

while True:
    data = requests.get(binance_url, params=params).json()
    kline = data[0]
    
    message = {
        "open_time": kline[0],
        "open": kline[1],
        "high": kline[2],
        "low": kline[3],
        "close": kline[4],
        "volume": kline[5]
    }
    
    producer.send("binance_topic", message)
    print("Sent to Kafka:", message)
    time.sleep(60) 
