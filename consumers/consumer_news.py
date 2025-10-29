from kafka import KafkaConsumer
import json
import pandas as pd
from sqlalchemy import create_engine

engine = create_engine("postgresql+psycopg2://postgres:postgres@postgres:5432/crypto_db")

consumer = KafkaConsumer(
    "news_topic",
    bootstrap_servers=['kafka:9092'],
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

for message in consumer:
    data = message.value
    df = pd.DataFrame([data])
    df.to_sql('crypto_news', engine, if_exists='append', index=False)
    print("Inserted into DB:", data)
