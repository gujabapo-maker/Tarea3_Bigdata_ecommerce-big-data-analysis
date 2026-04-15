from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, avg, count, sum as spark_sum, round as spark_round, current_timestamp
from pyspark.sql.types import StructType, StructField, StringType

schema = StructType([
    StructField("user_id", StringType(), True),
    StructField("device_type", StringType(), True),
    StructField("time_on_site", StringType(), True),
    StructField("cart_items", StringType(), True),
    StructField("purchase", StringType(), True)
])

spark = SparkSession.builder \
    .appName("EcommerceRealTime_V2") \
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
).withColumn("timestamp", current_timestamp())

# Métricas por dispositivo
summary_df = clean_df.groupBy("device_type").agg(
    spark_round(avg("cart_items"), 2).alias("promedio_carrito"),
    count("user_id").alias("total_eventos"),
    spark_round((spark_sum("purchase") / count("user_id")) * 100, 2).alias("tasa_conversion_%")
).orderBy(col("tasa_conversion_%").desc())

query = summary_df.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", "false") \
    .start()

query.awaitTermination()
