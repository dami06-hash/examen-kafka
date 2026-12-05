import json
from datetime import datetime
from kafka import KafkaConsumer
from pymongo import MongoClient

# Tabla de metadatos de los sensores
sensores_info = {
    "S-01": {"ubicacion": "Invernadero Norte", "responsable": "Ana"},
    "S-02": {"ubicacion": "Invernadero Sur", "responsable": "Pedro"},
    "S-03": {"ubicacion": "Almacén Semillas", "responsable": "Laura"},
    "S-04": {"ubicacion": "Zona de Cuarentena", "responsable": "Marc"},
}

coleccion = MongoClient("mongodb://localhost:27017")["invernadero"]["telemetria_enriquecida"]

consumer = KafkaConsumer(
    "telemetria-iot",
    bootstrap_servers=["localhost:9092"],
    group_id="grupo-iot",
    auto_offset_reset="earliest",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")))

print("Esperando telemetría...")

try:
    for mensaje in consumer:
        documento = mensaje.value
        # Enriquecimiento: se agregan ubicación y responsable
        documento.update(sensores_info[documento["sensor_id"]])
        documento["timestamp"] = datetime.now().isoformat(timespec="seconds")
        coleccion.insert_one(documento)
        print("Guardado:", documento)
except KeyboardInterrupt:
    print("Consumidor detenido")
finally:
    consumer.close()
