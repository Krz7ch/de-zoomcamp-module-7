# Module 7 Homework - Streaming

In this homework, we'll practice streaming with Kafka (Redpanda) and PyFlink.

We use Redpanda, a drop-in replacement for Kafka. It implements the same protocol, so any Kafka client library works with it unchanged.

For this homework we will be using Green Taxi Trip data from October 2025:

green_tripdata_2025-10.parquet

## Question 1: Redpanda version

Run rpk version inside the Redpanda container:


**docker exec -it workshop-redpanda-1 rpk version**

**Answer: v23.2.19**

## Question 2: Sending data to Redpanda

**Answer: 10 seconds**

![](Q2_1.png)

![](Q2_2.png)

## Question 3: Consumer - trip distance

Write a Kafka consumer that reads all messages from the green-trips topic (set auto_offset_reset='earliest').

Count how many trips have a trip_distance greater than 5.0 kilometers.

How many trips have trip_distance > 5?

**Answer: 8506**

![](Q3_1.png)

## Question 4: umbling window - pickup location

Create a Flink job that reads from green-trips and uses a 5-minute tumbling window to count trips per PULocationID.

Write the results to a PostgreSQL table with columns: window_start, PULocationID, num_trips.

After the job processes all data, query the results:

*SELECT PULocationID, num_trips
FROM <your_table>
ORDER BY num_trips DESC
LIMIT 3;*

Which PULocationID had the most trips in a single 5-minute window?

**Answer: 74**

![](Q4.png)

## Question 5: Session window - longest streak

Green_taxi_job.py changes for session window: 

![](Q5_1.png)

![](Q5_2.png)

**Answer: 81**

## Question 6: Tumbling window - largest tip

Create a Flink job that uses a 1-hour tumbling window to compute the total tip_amount per hour (across all locations).

Which hour had the highest total tip amount?

![](Q6_1.png)

![](Q6_2.png)

**Answer: 2025-10-16 18:00:00**