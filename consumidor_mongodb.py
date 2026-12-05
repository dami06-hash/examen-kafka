import json
from kafka import KafkaConsumer
from pymongo import MongoClient

coleccion = MongoClient("mongodb://localhost:27017")["invernadero"]["alertas_temperatura"]

consumer = KafkaConsumer(
    "alertas-criticas",
    bootstrap_servers=["localhost:9092"],
    group_id="grupo-mongodb",
    auto_offset_reset="earliest",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")))

print("Esperando alertas...")

try:
    for mensaje in consumer:
        coleccion.insert_one(mensaje.value)
        print("Alerta guardada:", mensaje.value)
except KeyboardInterrupt:
    print("Consumidor detenido")
finally:
    consumer.close()
