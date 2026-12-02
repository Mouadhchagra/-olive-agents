"""Spark Structured Streaming job.

Reads soil-readings, then
  1. archives every reading in Parquet (data/readings, one folder per day)      [given]
  2. computes, every 10 minutes and for each plot, the average and minimum moisture,
     and sends this "plot status" to the Kafka topic plot-status               [TODO 1, TODO 2]

Run (in the spark container):
  spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 /opt/work/stream_job.py
"""
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

BOOTSTRAP = "kafka:9092"
WORK = "/opt/work"

spark = SparkSession.builder.appName("olive-stream").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

SCHEMA = StructType([StructField("ts", StringType()), StructField("plot_id", StringType()),
                     StructField("sensor_id", StringType()), StructField("soil_moisture", DoubleType())])

readings = (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", BOOTSTRAP)
            .option("subscribe", "soil-readings")
            .option("startingOffsets", "latest")
            .load()
            .select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("r"))
            .select("r.*")
            .withColumn("ts", F.to_timestamp("ts")))

# 1. Archive of the raw readings (used by the question-answering agent) ------------- given
archive = (readings.withColumn("day", F.to_date("ts"))
           .writeStream.format("parquet")
           .option("path", f"{WORK}/data/readings")
           .option("checkpointLocation", f"{WORK}/checkpoints/readings")
           .partitionBy("day")
           .trigger(processingTime="30 seconds")
           .start())

# 2. Plot status every 10 minutes ----------------------------------------------------
# TODO 1: with a watermark of 10 minutes on "ts", group the readings by
#         10-minute window and plot_id, and compute:
#           avg_moisture (rounded to 1 decimal), min_moisture, n_readings
# The watermark tells Spark: "a reading can arrive up to 10 minutes late, not more".
# So Spark can close a window, send its result ONCE (append mode) and forget it.
plot_status = (readings                                          # the stream of readings from Kafka
               .withWatermark("ts", "10 minutes")                # wait at most 10 min for late readings
               .groupBy(F.window("ts", "10 minutes"),            # one box per 10 minutes of sensor time
                        F.col("plot_id"))                        # ... and per plot (P1..P6)
               .agg(F.round(F.avg("soil_moisture"), 1).alias("avg_moisture"),   # average, 1 decimal
                    F.min("soil_moisture").alias("min_moisture"),               # smallest value (0.0 = broken)
                    F.count("*").alias("n_readings")))                          # how many readings (normally 4)

# TODO 2: Kafka needs two string columns: "key" (the plot_id) and "value" (a JSON text with
#         window_start, plot_id, avg_moisture, min_moisture, n_readings).
#         Hint: F.to_json(F.struct(...)) and F.col("window.start").cast("string")
# key = plot_id  -> all the messages of one plot go to the same Kafka partition (kept in order)
to_kafka = plot_status.select(                                   # keep only the 2 columns Kafka wants
    F.col("plot_id").alias("key"),                               # column 1: key = the plot (e.g. "P3")
    F.to_json(                                                   # 3. turn the package into JSON text
        F.struct(                                                # 2. pack these 5 columns into 1 object
            F.col("window.start").cast("string").alias("window_start"),  # 1. start of the window, as text
            F.col("plot_id"),
            F.col("avg_moisture"),
            F.col("min_moisture"),
            F.col("n_readings"))
    ).alias("value"))                                            # column 2: value = the JSON text

query = (to_kafka.writeStream.format("kafka")
         .option("kafka.bootstrap.servers", BOOTSTRAP)
         .option("topic", "plot-status")
         .option("checkpointLocation", f"{WORK}/checkpoints/plot-status")
         .outputMode("append")                        # one message per window, once it is final
         .trigger(processingTime="10 seconds")
         .start())

print("Streaming job running: soil-readings → plot-status + Parquet archive. Ctrl+C to stop.")
spark.streams.awaitAnyTermination()
