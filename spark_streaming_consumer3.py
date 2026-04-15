from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, avg, count, sum as spark_sum, round as spark_round, window, current_timestamp
from pyspark.sql.types import StructType, StructField, StringType

schema = StructType([
    StructField("user_id", StringType(), True),
    StructField("device_type", StringType(), True),
    StructField("time_on_site", StringType(), True),
    StructField("cart_items", StringType(), True),
    StructField("purchase", StringType(), True)
])

spark = SparkSession.builder \
    .appName("EcommerceRealTime_V3_Windowed") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "ecommerce_events") \
    .option("startingOffsets", "latest") \
    .load()

json_df = df.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("data")) \
    .select("data.*")

clean_df = json_df.select(
    col("user_id"),
    col("device_type"),
    col("time_on_site").cast("double"),
    col("cart_items").cast("int"),
    col("purchase").cast("int")
).withColumn("processing_time", current_timestamp())

# Análisis por ventana de 1 minuto
windowed_stats = clean_df \
    .groupBy(
        window(col("processing_time"), "1 minute"),
        col("device_type")
    ) \
    .agg(
        spark_round(avg("cart_items"), 2).alias("avg_cart_items"),
        count("user_id").alias("events_in_minute"),
        spark_round((spark_sum("purchase") / count("user_id")) * 100, 2).alias("conv_rate_%")
    ) \
    .orderBy(col("window").desc())

query = windowed_stats.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", "false") \
    .option("numRows", "20") \
    .start()

query.awaitTermination()
