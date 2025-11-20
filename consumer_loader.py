import json
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable
from crate import client
from crate.client.exceptions import ConnectionError as CrateConnectionError
import time

KAFKA_TOPIC = "raw_stock_data"
KAFKA_SERVER = "kafka:9092"
CRATE_SERVER = "http://cratedb:4200"

def connect_to_crate():
    """Tries to connect to CrateDB, retrying if necessary."""
    retries = 5
    while retries > 0:
        try:
            connection = client.connect(CRATE_SERVER)
            print("Connected to CrateDB.")
            return connection
        except CrateConnectionError:
            print(f"CrateDB not available. Retrying in 5 seconds... ({retries} retries left)")
            retries -= 1
            time.sleep(5)
            
    raise Exception("Could not connect to CrateDB. Aborting.")

def create_consumer():
    """Tries to connect to Kafka consumer, retrying if necessary."""
    retries = 5
    while retries > 0:
        try:
            consumer = KafkaConsumer(
                KAFKA_TOPIC,
                bootstrap_servers=KAFKA_SERVER,
                auto_offset_reset='earliest',
                consumer_timeout_ms=10000, # Wait 10 seconds for messages
                value_deserializer=lambda x: json.loads(x.decode('utf-8'))
            )
            print("Connected to Kafka consumer.")
            return consumer
        except NoBrokersAvailable:
            print(f"Kafka not available. Retrying in 5 seconds... ({retries} retries left)")
            retries -= 1
            time.sleep(5)

    raise Exception("Could not connect to Kafka. Aborting.")

def main():
    db_conn = connect_to_crate()
    consumer = create_consumer()
    cursor = db_conn.cursor()

    # --- THIS IS THE TRUNCATE LOGIC ---
    try:
        print("Truncating 'stocks' table before load...")
        cursor.execute("DELETE from stocks")
        print("Table truncated successfully.")
    except Exception as e:
        print(f"Error truncating table: {e}")
        raise e
    # -----------------------------------

    insert_sql = "INSERT INTO stocks (symbol, price, trade_time) VALUES (?, ?, ?)"
    
    print("Starting consumer loop...")
    message_count = 0
    try:
        for message in consumer:
            data = message.value
            
            symbol = data.get('symbol')
            price = data.get('lastPrice')
            trade_time = data.get('timestamp') 
            
            if symbol and price and trade_time:
                cursor.execute(insert_sql, (symbol, price, trade_time))
                message_count += 1
                print(f"Loaded data for {symbol} at {trade_time}")
            else:
                print(f"Skipping incomplete message: {data}")

    except Exception as e:
        print(f"An error occurred during consumption: {e}")
    finally:
        print(f"Consumer job finished. Processed {message_count} messages.")
        cursor.close()
        db_conn.close()
        consumer.close()

if __name__ == "__main__":
    main()