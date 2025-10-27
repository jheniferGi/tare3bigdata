import pandas as pd
from kafka import KafkaProducer
import json

# Ruta absoluta al CSV
ruta_csv = "/home/vboxuser/tarea3bigdata/data/defunciones_limpio/part-00000-8b0582c3-d9ad-4370-b681-444b8f43476b-c000.csv"

# Como no hay encabezados, indicamos header=None
df = pd.read_csv(ruta_csv, header=None)

# Crear productor de Kafka
producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# Enviar los datos al topic
for index, row in df.iterrows():
    mensaje = {
        "Municipio": row[1],       # columna 2 en CSV
        "Sexo": row[8],            # columna 9 en CSV
        "Edad Fallecido": row[12], # columna 13 en CSV
        "Fecha defunción": row[6]  # columna 7 en CSV
    }
    producer.send("defunciones", value=mensaje)
    print("📤 Enviado:", mensaje)

producer.flush()
