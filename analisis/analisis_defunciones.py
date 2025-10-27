from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count

# Crear sesión de Spark
spark = SparkSession.builder.appName("analisis_defunciones").getOrCreate()

# Leer los datos procesados
df = spark.read.option("header", True).csv("resultados/defunciones_procesadas")

# --- 1️⃣ Cantidad de defunciones por sexo ---
sexo_df = df.groupBy("Sexo").agg(count("*").alias("Cantidad_Defunciones"))
sexo_df.show()

# --- 2️⃣ Cantidad de defunciones por tipo (fetal / no fetal) ---
tipo_df = df.groupBy("Tipo Defunción").agg(count("*").alias("Cantidad_Defunciones"))
tipo_df.show()

# --- 3️⃣ Cantidad de defunciones por grupo de edad ---
edad_df = df.groupBy("Tipo Edad Fallecido").agg(count("*").alias("Cantidad_Defunciones"))
edad_df.show()

# --- 4️⃣ Cantidad de defunciones por municipio de residencia ---
municipio_df = df.groupBy("Municipio Residencia Habitual").agg(count("*").alias("Cantidad_Defunciones"))
municipio_df.show()

# --- 5️⃣ Cantidad de defunciones por área de residencia ---
area_df = df.groupBy("Área Residencia Habitual").agg(count("*").alias("Cantidad_Defunciones"))
area_df.show()

# --- 6️⃣ Cantidad de defunciones por causa natural / no natural ---
causa_df = df.groupBy("Causa Muerte Natural").agg(count("*").alias("Cantidad_Defunciones"))
causa_df.show()

# --- Guardar resultados ---
sexo_df.write.mode("overwrite").option("header", True).csv("resultados/analisis/defunciones_por_sexo")
tipo_df.write.mode("overwrite").option("header", True).csv("resultados/analisis/defunciones_por_tipo")
edad_df.write.mode("overwrite").option("header", True).csv("resultados/analisis/defunciones_por_edad")
municipio_df.write.mode("overwrite").option("header", True).csv("resultados/analisis/defunciones_por_municipio")
area_df.write.mode("overwrite").option("header", True).csv("resultados/analisis/defunciones_por_area")
causa_df.write.mode("overwrite").option("header", True).csv("resultados/analisis/defunciones_por_causa")

print("✅ Análisis completado. Archivos guardados en resultados/analisis/")

