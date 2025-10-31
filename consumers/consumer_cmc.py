from kafka import KafkaConsumer
import json
import pandas as pd
from sqlalchemy import create_engine

engine = create_engine("postgresql+psycopg2://postgres:postgres@postgres:5432/crypto_db")

consumer = KafkaConsumer(
    "cmc_topic",
    bootstrap_servers=['kafka:9092'],
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

for message in consumer:
    data = message.value
    # Normalize types before inserting
    df = pd.DataFrame([data])
    if 'timestamp' in df.columns:
        df['timestamp'] = pd.to_datetime(df['timestamp'])
    for col in ['price', 'market_cap']:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors='coerce')

    df.to_sql('cmc_prices', engine, if_exists='append', index=False)
    print("Inserted into DB:", data)
