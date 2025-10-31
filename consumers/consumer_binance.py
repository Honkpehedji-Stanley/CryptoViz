from kafka import KafkaConsumer
import json
import pandas as pd
from sqlalchemy import create_engine
from datetime import datetime

engine = create_engine("postgresql+psycopg2://postgres:postgres@postgres:5432/crypto_db")

consumer = KafkaConsumer(
    "binance_topic",
    bootstrap_servers=['kafka:9092'],
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

for message in consumer:
    data = message.value

    if isinstance(data.get("open_time"), (int, float)):
        data["open_time"] = datetime.utcfromtimestamp(data["open_time"] / 1000.0)
    # Normalize types before inserting to Postgres
    df = pd.DataFrame([data])

    # Ensure timestamp column
    if df.get('open_time') is not None:
        df['open_time'] = pd.to_datetime(df['open_time'])

    # Coerce numeric columns to floats (ignore empty strings)
    for col in ['open', 'high', 'low', 'close', 'volume']:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors='coerce')

    df.to_sql('binance_prices', engine, if_exists='append', index=False)
    print("Inserted into DB:", data)
