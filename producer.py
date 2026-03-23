import pandas as pd
import json
from time import time
from kafka import KafkaProducer

# Configuration
BOOTSTRAP_SERVERS = ['localhost:19092'] # external port mapped to Kafka containter
TOPIC_NAME = 'green-trips'
# The file has to be in the same directory as this script, or provide the correct path to it.
INPUT_DATA = 'green_tripdata_2025-10.parquet' 

# 1. Inicjalizacja producenta
producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda x: json.dumps(x).encode('utf-8')
)

# 2. Reading data from Parquet file
df = pd.read_parquet(INPUT_DATA)
columns = [
    'lpep_pickup_datetime', 'lpep_dropoff_datetime', 'PULocationID', 
    'DOLocationID', 'passenger_count', 'trip_distance', 'tip_amount', 'total_amount'
]
df = df[columns]

# 3. Datetime columnds conversion
df['lpep_pickup_datetime'] = df['lpep_pickup_datetime'].astype(str)
df['lpep_dropoff_datetime'] = df['lpep_dropoff_datetime'].astype(str)

# --- timestamp ---
t0 = time()

for row in df.itertuples(index=False):
    row_dict = row._asdict()
    producer.send(TOPIC_NAME, value=row_dict)

producer.flush()

t1 = time()
# --------------------

print(f'Sent {len(df)} records.')
print(f'took {(t1 - t0):.2f} seconds')