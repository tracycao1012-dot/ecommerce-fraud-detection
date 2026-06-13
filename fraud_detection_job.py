import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, sum as _sum, session_window
from pyspark.sql.types import StructType, StructField, StringType, TimestampType

def main():
    # Initialize SparkSession
    spark = SparkSession.builder \
        .appName("EcommerceFraudDetection") \
        .master("local[*]") \
        .getOrCreate()

    # Suppress verbose logging
    spark.sparkContext.setLogLevel("WARN")

    # Define schema matching the real data
    schema = StructType([
        StructField("event_time", TimestampType(), True),
        StructField("event_type", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("category_id", StringType(), True),
        StructField("category_code", StringType(), True),
        StructField("brand", StringType(), True),
        StructField("price", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("user_session", StringType(), True)
    ])

    input_dir = os.path.join(os.getcwd(), "data/real_input")
    print(f"Reading stream from: {input_dir}")

    # Read streaming data from CSV
    # Using readStream to simulate real-time ingestion from a directory
    streaming_df = spark.readStream \
        .format("csv") \
        .option("header", "true") \
        .schema(schema) \
        .load(input_dir)

    # Assignment Requirements:
    # - Window: Session 30 min gap
    # - Task: Group events per user by session window. Flag users adding >5 items to cart within a session without a purchase event.
    # - Alert: Cart-without-purchase in session -> fraud flag with user ID and session start time.

    # Apply watermark to handle late data
    watermarked_df = streaming_df.withWatermark("event_time", "10 minutes")

    # Group by session window (30 minute gap) and user_id
    # Calculate cart count and purchase count within each session
    session_agg_df = watermarked_df.groupBy(
        session_window(col("event_time"), "30 minutes").alias("session"),
        col("user_id")
    ).agg(
        _sum(when(col("event_type") == "cart", 1).otherwise(0)).alias("cart_count"),
        _sum(when(col("event_type") == "purchase", 1).otherwise(0)).alias("purchase_count")
    )

    # Filter for the alert condition: >5 carts and 0 purchases
    fraud_alerts = session_agg_df.filter((col("cart_count") > 5) & (col("purchase_count") == 0))

    # Select the required output columns for the alert
    # Alert should have user ID and session start time
    final_alerts = fraud_alerts.select(
        col("user_id"),
        col("session.start").alias("session_start"),
        col("session.end").alias("session_end"),
        col("cart_count")
    )

    # Output the alerts to the console
    query = final_alerts.writeStream \
        .outputMode("append") \
        .format("console") \
        .option("truncate", "false") \
        .trigger(processingTime="5 seconds") \
        .start()

    query.awaitTermination()

if __name__ == "__main__":
    main()
