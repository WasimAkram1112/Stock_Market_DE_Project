import time
import json
import requests
from kafka import KafkaProducer

#Define variables for API
API_KEY="da23769r01qp0a26hru0da23769r01qp0a26hrug"
BASE_URL = "https://finnhub.io/api/v1/quote"
SYMBOLS = ["AAPL", "MSFT", "TSLA", "GOOGL", "AMZN"] # stock prices of 5 companies

#Initial Producer
producer = KafkaProducer (
    # If we run inside the docker, we can use local host,
    # but As it running on host PC we use this port
    # which we configured in docker-consumer.yaml file at KAFKA_ADVERTISED_LISTENERS
    #bootstrap_servers=["host.docker.internal:29092"], 
    bootstrap_servers=["localhost:29092"],
    # kafka streams the data in bytes. Not in direct json files. json.dumps(v) convert py dictionary files into json files
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

#Retrive Data
def fetch_quote(symbol):
    url = f"{BASE_URL}?symbol={symbol}&token={API_KEY}"
    try:
        response = requests.get(url)
        response.raise_for_status()
        data = response.json()
        data["symbol"] = symbol
        data["fetched_at"] = int (time.time())
        return data
    except Exception as e:
        print(f"Error fetching {symbol}: {e}")
        return None

#Looping and Pushing to Stream
while True:
    for symbol in SYMBOLS:
        quote = fetch_quote(symbol)
        if quote:
            print(f"Producing: {quote}")
            producer.send("stock-quotes", value=quote)
    time.sleep(6)