import time
import json
import csv
from kafka import KafkaProducer


# 1. CONFIGURACIÓN DE KAFKA

# Definimos el servidor de Kafka y cómo se codificarán los mensajes (a JSON)
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

topic_name = 'ecommerce_events'
csv_file_path = '/home/vboxuser/ecommerce_user_behavior_8000.csv'

print(f"Iniciando el productor de Kafka...")
print(f"Topic: {topic_name}")
print(f"Fuente de datos: {csv_file_path}\n")


# 2. LECTURA Y ENVÍO DE DATOS EN TIEMPO REAL

try:
    # Abrimos el archivo CSV
    with open(csv_file_path, mode='r', encoding='utf-8') as file:
        # DictReader convierte cada fila automáticamente en un diccionario usando los encabezados
        csv_reader = csv.DictReader(file)
        contador = 0
        for row in csv_reader:

            # Reemplazamos los campos vacíos por "0" o nulos para evitar errores en Spark
            clean_row = {k: (v if v != '' else None) for k, v in row.items()}

            # Enviar el mensaje al topic
            producer.send(topic_name, value=clean_row)
            contador += 1

            print(f"[Evento {contador}] Enviado usuario {clean_row.get('user_id', 'N/A')} -> Dispositivo: {clean_row.get('device_type', 'N/A')}")

            # Pausa de 1 segundo para simular tráfico en tiempo real
            time.sleep(1)

except FileNotFoundError:
    print(f"ERROR: No se encontró el archivo en la ruta {csv_file_path}")
except KeyboardInterrupt:
    print("\nProductor detenido manualmente por el usuario.")
finally:
    # Asegurarnos de que todos los mensajes se envíen antes de cerrar
    producer.flush()
    producer.close()
    print("Conexión con Kafka cerrada correctamente.")
