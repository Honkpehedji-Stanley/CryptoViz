from kafka import KafkaProducer
import json
import requests
import time
from textblob import TextBlob
from dateutil import parser

producer = KafkaProducer(
    bootstrap_servers=['kafka:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

news_url = "https://api.coinmarketcap.com/content/v3/news"
params = {"coins": "1"}

while True:
    response = requests.get(news_url, params=params).json()

    for item in response["data"]:
        title = item["meta"]["title"]
        url = item["meta"]["sourceUrl"]
        timestamp = parser.parse(item["meta"]["createdAt"])
        sentiment = TextBlob(title).sentiment.polarity

        message = {
            "title": title,
            "url": url,
            "timestamp": timestamp.isoformat(),
            "sentiment_score": sentiment
        }

        producer.send("news_topic", message)
        print("Sent to Kafka:", message)

    time.sleep(300)
