from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, avg, window, current_timestamp
from pyspark.sql.types import StructType, StructField, StringType

# 1. Esquema simplificado
schema = StructType([
    StructField("user_id", StringType(), True),
    StructField("device_type", StringType(), True),
    StructField("time_on_site", StringType(), True),
    StructField("cart_items", StringType(), True)
])

spark = SparkSession.builder \
    .appName("EcommerceRealTime") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# 2. Lectura de Kafka
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "ecommerce_events") \
    .option("startingOffsets", "latest") \
    .load()

# 3. Transformación
json_df = df.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("data")) \
    .select("data.*")

# 4. Limpieza y casteo
clean_df = json_df.select(
    col("user_id"),
    col("device_type"),
    col("time_on_site").cast("double"),
    col("cart_items").cast("int")
).withColumn("timestamp", current_timestamp())

# 5. Agregación básica (Promedio de items en carrito)
summary_df = clean_df.groupBy("device_type").agg(avg("cart_items").alias("promedio_carrito"))

# 6. Salida a Consola
query = summary_df.writeStream \
    .outputMode("complete") \
    .format("console") \
    .start()

query.awaitTermination()
