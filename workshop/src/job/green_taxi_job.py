import os
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.table import StreamTableEnvironment

def run_green_taxi_job():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)
    t_env = StreamTableEnvironment.create(env)

    # 1. Definicja ŹRÓDŁA (z tip_amount)
    t_env.execute_sql("""
        CREATE TABLE green_trips (
            PULocationID INT,
            lpep_pickup_datetime STRING,
            tip_amount DOUBLE,
            event_timestamp AS TO_TIMESTAMP(lpep_pickup_datetime, 'yyyy-MM-dd HH:mm:ss'),
            WATERMARK FOR event_timestamp AS event_timestamp - INTERVAL '5' SECOND
        ) WITH (
            'connector' = 'kafka',
            'topic' = 'green-trips',
            'properties.bootstrap.servers' = '172.19.0.3:9092',
            'properties.group.id' = 'flink-consumer-group',
            'scan.startup.mode' = 'earliest-offset',
            'format' = 'json'
        )
    """)

    # 2. Definicja UJŚCIA (Postgres)
    t_env.execute_sql("""
        CREATE TABLE processed_trips (
            window_start TIMESTAMP(3),
            PULocationID INT,
            num_trips DOUBLE
        ) WITH (
            'connector' = 'jdbc',
            'url' = 'jdbc:postgresql://db:5432/zoomcamp',
            'table-name' = 'processed_trips',
            'username' = 'root',
            'password' = 'root'
        )
    """)

    # 3. Logika: 1-hour Tumbling Window dla sumy napiwków
    t_env.execute_sql("""
        INSERT INTO processed_trips
        SELECT 
            TUMBLE_START(event_timestamp, INTERVAL '1' HOUR) AS window_start,
            0 AS PULocationID,
            SUM(tip_amount) AS num_trips
        FROM green_trips
        GROUP BY 
            TUMBLE(event_timestamp, INTERVAL '1' HOUR)
    """)

if __name__ == '__main__':
    run_green_taxi_job()