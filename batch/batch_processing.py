from pyspark.sql import SparkSession
from pyspark.sql.functions import col, year, to_date

# Crear sesión de Spark
spark = SparkSession.builder \
    .appName("BatchProcessingDefunciones") \
    .getOrCreate()

# Ruta de datos y resultados
ruta_datos = "data/defunciones_limpio/part-00000-8b0582c3-d9ad-4370-b681-444b8f43476b-c000.csv"
ruta_salida = "resultados/defunciones_procesadas"

# ==========================
# 1️⃣ Cargar CSV sin encabezado
# ==========================
df = spark.read.option("header", False).csv(ruta_datos)

# Asignar nombres de columnas
df = df.toDF(
    "Departamento Defunción", "Municipio Defunción", "Área Defunción",
    "Sitio Defunción", "IPS", "Tipo Defunción", "Fecha defunción",
    "Hora Defunción", "Sexo", "País Nacimiento Fallecido",
    "Estado Conyugal Fallecido", "Tipo Edad Fallecido",
    "Edad Fallecido", "Nivel Educación Fallecido",
    "Ocupación Fallecido", "Etnia Fallecido",
    "País Residencia Habitual", "Departamento Residencia Habitual",
    "Municipio Residencia Habitual", "Área Residencia Habitual",
    "Régimen Afiliación", "Aseguradora", "Causa Muerte Natural"
)

print("✅ Datos cargados correctamente:")
df.show(5)

# ==========================
# 2️⃣ Limpieza básica
# ==========================
df = df.dropDuplicates()
df = df.dropna(subset=["Fecha defunción", "Sexo", "Edad Fallecido"])

# ==========================
# 3️⃣ Conversión de tipos
# ==========================
df = df.withColumn("Edad Fallecido", col("Edad Fallecido").cast("integer"))
df = df.withColumn("Fecha defunción", to_date(col("Fecha defunción"), "yyyy MMM dd hh:mm:ss a"))

# ==========================
# 4️⃣ Nueva columna: año
# ==========================
df = df.withColumn("Año Defunción", year(col("Fecha defunción")))

# ==========================
# 5️⃣ Análisis exploratorio (EDA)
# ==========================
print("📊 Defunciones por sexo:")
df.groupBy("Sexo").count().show()

print("📊 Promedio de edad por año:")
df.groupBy("Año Defunción").avg("Edad Fallecido").show()

# ==========================
# 6️⃣ Guardar resultados
# ==========================
df.write.mode("overwrite").csv(ruta_salida, header=True)
print(f"✅ Resultados guardados en: {ruta_salida}")

spark.stop()
