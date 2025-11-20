import requests  # We'll use requests, which is already in your Dockerfile
import json
import time
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable
from datetime import datetime

# --- IMPORTANT: PASTE YOUR KEY HERE ---
API_KEY = "PZWW2D0NK6OTNWEC"
# -------------------------------------

STOCKS_TO_TRACK = [
    "RELIANCE.BSE",
    "TCS.BSE",
    "HDFCBANK.BSE",
    "INFY.BSE",
    "BAJAJFINSV.BSE",
    "JIOFIN.BSE",
    "MARUTI.BSE",
    "KOTAKBANK.BSE",
    "HCLTECH.BSE",
    "ICICIBANK.BSE",
    "IDFC.BSE",
    "SIEMENS.BSE",
    "TVSMOTOR.BSE"
]
KAFKA_TOPIC = "raw_stock_data"
KAFKA_SERVER = "kafka:9092"

def create_producer():
    """Tries to connect to Kafka producer, retrying if necessary."""
    retries = 5
    while retries > 0:
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_SERVER,
                value_serializer=lambda v: json.dumps(v).encode('utf-8')
            )
            print("Connected to Kafka producer.")
            return producer
        except NoBrokersAvailable:
            print(f"Kafka not available. Retrying in 5 seconds... ({retries} retries left)")
            retries -= 1
            time.sleep(5)
    
    raise Exception("Could not connect to Kafka. Aborting.")

def get_stock_data_alphavantage(symbol):
    """Fetches stock data from Alpha Vantage."""
    try:
        api_url = f"https://www.alphavantage.co/query?function=GLOBAL_QUOTE&symbol={symbol}&apikey={API_KEY}"
        
        response = requests.get(api_url)
        response.raise_for_status() # Raise an error for bad responses (4xx, 5xx)
        data = response.json()
        
        info = data.get("Global Quote")

        # Check for API errors or rate-limiting
        if not info or not info.get("01. symbol"):
            print(f"--- API Error/Limit for {symbol}: {data.get('Note', 'Empty response')} ---")
            return None

        # --- Parse the Alpha Vantage response ---
        # We create the *exact same* data format our consumer expects
        stock_data = {
            "symbol": info.get("01. symbol"),
            "lastPrice": float(info.get("05. price")),
            # Global quote doesn't have a reliable timestamp, so we use the
            # time the data was fetched, just like our fallback logic.
            "timestamp": int(datetime.now().timestamp() * 1000)
        }
        
        if stock_data["symbol"] and stock_data["lastPrice"]:
            return stock_data
        else:
            print(f"Incomplete data from Alpha Vantage for {symbol}: {data}")
            return None
            
    except Exception as e:
        print(f"--- Critical Error for {symbol}: {e} ---")
        return None

def main():
    producer = create_producer()
    print(f"Fetching data for {len(STOCKS_TO_TRACK)} stocks from Alpha Vantage...")
    
    success_count = 0
    
    for symbol in STOCKS_TO_TRACK:
        stock_data = get_stock_data_alphavantage(symbol)
        
        if stock_data:
            print(f"Sending data for {symbol} to Kafka...")
            producer.send(KAFKA_TOPIC, value=stock_data)
            success_count += 1
        else:
            print(f"No valid data received for {symbol}")
        
        # --- IMPORTANT ---
        # The free Alpha Vantage API has a limit of 25 requests per day.
        # Your list of 14 tickers is fine, but you must add a delay
        # to avoid hitting the "per-minute" limit.
        time.sleep(15) # Wait 15 seconds between requests
        # ---------------

    producer.flush()
    producer.close()
    
    if success_count == 0:
        raise Exception("CRITICAL FAILURE: Failed to fetch any stock data from Alpha Vantage.")
    
    print(f"Producer job finished. Successfully fetched {success_count} tickers.")

if __name__ == "__main__":
    main()