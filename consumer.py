import json
from kafka import KafkaConsumer

# Configuration
BOOTSTRAP_SERVERS = ['localhost:19092']
TOPIC_NAME = 'green-trips'

# 1. Initialization
consumer = KafkaConsumer(
    TOPIC_NAME,
    bootstrap_servers=BOOTSTRAP_SERVERS,
    auto_offset_reset='earliest', # Read from the beginning of the topic
    enable_auto_commit=True,
    group_id='zoomcamp-homework-group', 
    value_deserializer=lambda x: json.loads(x.decode('utf-8')),
    consumer_timeout_ms=5000 # Close the consumer if no new message is received within 5s
)

print("Starting to read messages...")

# 2.    Counting trips with distance > 5.0
count_long_trips = 0

try:
    for message in consumer:
        trip_data = message.value
        # Count trips with distance greater than 5.0 
        if trip_data.get('trip_distance', 0) > 5.0:
            count_long_trips += 1
except Exception as e:
    print(f"Error: {e}")

print(f"Number of trips with distance > 5.0: {count_long_trips}")