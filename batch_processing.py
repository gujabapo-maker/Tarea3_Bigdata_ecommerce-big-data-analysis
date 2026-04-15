from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, count, avg, round as spark_round, sum as spark_sum, corr
from pyspark.sql.types import DoubleType, IntegerType
import os

# 1. INICIAR SESIÓN DE SPARK

spark = SparkSession.builder \
    .appName("EcommerceBatchAnalysis_Optimized") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")


# 2. CARGAR DATOS 
path = "/home/vboxuser/ecommerce_user_behavior_8000.csv"

# Verificar que el archivo existe
if not os.path.exists(path):
    print(f"❌ ERROR: No se encuentra el archivo en {path}")
    exit(1)

print(f"✅ Cargando archivo: {path}")
df = spark.read.csv(path, header=True, inferSchema=True)

print("=== ESQUEMA INICIAL ===")
df.printSchema()

# 3. LIMPIEZA Y TRANSFORMACIÓN OPTIMIZADA

# Definimos las columnas por tipo
int_columns = ["user_id", "pages_viewed", "previous_purchases", "cart_items", "purchase"]
double_columns = ["age", "time_on_site", "avg_session_time", "bounce_rate"]

# Casting masivo en un solo SELECT
df_casted = df.select(
    *[col(c).cast(IntegerType()).alias(c) if c in int_columns else
      col(c).cast(DoubleType()).alias(c) if c in double_columns else
      col(c) for c in df.columns]
)

# Manejo de nulos (Imputación de datos)
df_clean = df_casted.fillna({
    "device_type": "Unknown",
    "gender": "Unknown",
    "age": 30.0,
    "time_on_site": 0.0,
    "pages_viewed": 0,
    "previous_purchases": 0,
    "cart_items": 0,
    "avg_session_time": 0.0,
    "bounce_rate": 0.0,
    "purchase": 0
})

# Filtros de integridad
df_clean = df_clean.filter(
    (col("user_id").isNotNull()) & 
    (col("age").between(18, 100)) & 
    (col("bounce_rate").between(0, 100))
)


# 4. INGENIERÍA DE CARACTERÍSTICAS


# Variable categórica para legibilidad
df_clean = df_clean.withColumn(
    "is_purchased",
    when(col("purchase") == 1, "Yes").otherwise("No")
)

# Segmentación de edades para el análisis
df_clean = df_clean.withColumn("age_group",
    when(col("age") < 25, "18-24")
    .when(col("age") < 35, "25-34")
    .when(col("age") < 45, "35-44")
    .when(col("age") < 55, "45-54")
    .otherwise("55+")
)


# 5. ANÁLISIS EXPLORATORIO (EDA)


print("\n" + "="*50)
print("RESUMEN DE RESULTADOS")
print("="*50)

# Total registros procesados
total_limpios = df_clean.count()
print(f"\nTotal de registros limpios: {total_limpios}")

# Análisis por Dispositivo
print("\n1. RENDIMIENTO POR DISPOSITIVO:")
df_clean.groupBy("device_type").agg(
    spark_round(avg("purchase") * 100, 2).alias("conv_rate_%"),
    spark_round(avg("pages_viewed"), 2).alias("avg_pages"),
    count("user_id").alias("total_users")
).orderBy(col("conv_rate_%").desc()).show()

# Correlaciones críticas
print("\n2. FACTORES QUE INFLUYEN EN LA COMPRA (CORRELACIÓN):")
df_clean.select(
    spark_round(corr("pages_viewed", "purchase"), 3).alias("paginas_vs_compra"),
    spark_round(corr("cart_items", "purchase"), 3).alias("carrito_vs_compra"),
    spark_round(corr("time_on_site", "purchase"), 3).alias("tiempo_vs_compra")
).show()

# 6. PERSISTENCIA DE DATOS


# Guardar en formato Parquet 
output_parquet = "/home/vboxuser/ecommerce_clean.parquet"
output_csv = "/home/vboxuser/ecommerce_clean_final.csv"

df_clean.write.mode("overwrite").parquet(output_parquet)
df_clean.write.mode("overwrite").option("header", "true").csv(output_csv)

print(f"\n Procesamiento completado.")
print(f" Parquet: {output_parquet}")
print(f" CSV: {output_csv}")
