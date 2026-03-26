from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, sum, to_timestamp, window
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

# Create Spark session
spark = SparkSession.builder.appName("Task3").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

# Schema
schema = StructType([
    StructField("trip_id", StringType(), True),
    StructField("driver_id", StringType(), True),
    StructField("distance_km", DoubleType(), True),
    StructField("fare_amount", DoubleType(), True),
    StructField("timestamp", StringType(), True)
])

# Read stream
raw_df = spark.readStream.format("socket") \
    .option("host", "localhost") \
    .option("port", 9999) \
    .load()

# Parse JSON
parsed_df = raw_df.select(from_json(col("value"), schema).alias("data")).select("data.*")

# Convert timestamp
parsed_df = parsed_df.withColumn("event_time", to_timestamp(col("timestamp"), "yyyy-MM-dd HH:mm:ss"))

# Watermark
watermarked_df = parsed_df.withWatermark("event_time", "1 minute")

# 5-minute window, sliding every 1 minute
windowed_df = watermarked_df.groupBy(
    window(col("event_time"), "5 minutes", "1 minute")
).agg(
    sum("fare_amount").alias("total_fare")
).select(
    col("window.start").alias("window_start"),
    col("window.end").alias("window_end"),
    col("total_fare")
)

# Write each batch to CSV
def write_each_batch(df, epoch_id):
    df.coalesce(1).write.mode("overwrite").option("header", True).csv(f"outputs/task_3/batch_{epoch_id}")

query = windowed_df.writeStream \
    .outputMode("append") \
    .foreachBatch(write_each_batch) \
    .start()

query.awaitTermination()