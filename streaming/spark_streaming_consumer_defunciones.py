from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StringType, IntegerType
from pyspark.sql.functions import from_json, col

spark = SparkSession.builder \
    .appName("StreamingDefunciones") \
    .getOrCreate()

# Esquema esperado
schema = StructType() \
    .add("Municipio", StringType()) \
    .add("Sexo", StringType()) \
    .add("Edad Fallecido", IntegerType()) \
    .add("Fecha defunción", StringType())

# Conexión a Kafka
df_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "defunciones") \
    .option("startingOffsets", "latest") \
    .load()

# Parsear JSON recibido
df_parsed = df_stream.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("data")) \
    .select("data.*")

# Mostrar flujo en consola
consulta = df_parsed.writeStream \
    .outputMode("append") \
    .format("console") \
    .start()

consulta.awaitTermination()
