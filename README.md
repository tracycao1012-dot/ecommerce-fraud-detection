# E-Commerce Fraud Detection (Spark Structured Streaming)

This repository contains the solution for Scenario C of the Real-Time Stream Processing Assignment.

## Scenario C: E-Commerce Fraud Detection
- **Window Type:** Session Window (30 minute gap)
- **Task:** Detect bot or fraud patterns in user clickstreams on an e-commerce platform. Group events per user by session window. Flag users adding >5 items to cart within a session without a purchase event.
- **Alert:** `Cart-without-purchase in session -> fraud flag with user ID and session start time.`

## Prerequisites
- Python 3.7+
- Apache Spark (PySpark)

You can install PySpark via pip if you haven't already:
```bash
pip install pyspark
```

## How to Run the Project

This project uses two scripts to simulate a real-time data stream and process it with Spark.

### Step 1: Start the Data Generator
Open a terminal and run the data generator script. This script synthesizes e-commerce events and writes them into the `data/input` directory in batches, simulating a real-time data stream. It also injects a few "fraudulent" users that meet the alert condition.

```bash
python generate_stream.py
```

### Step 2: Start the Spark Streaming Job
Open a **second** terminal window and submit the Spark job. The job will watch the `data/input` directory, process the incoming CSV files using a 30-minute session window, and print the fraud alerts to the console.

```bash
spark-submit fraud_detection_job.py
```
*(Alternatively, you can run `python fraud_detection_job.py` depending on your environment setup).*

### Expected Output
In the console running the Spark job, you should see output tables logging the fraud alerts as the stream is processed. The table will list the `user_id`, `session_start`, `session_end`, and `cart_count` for users who added more than 5 items to their cart without checking out.
