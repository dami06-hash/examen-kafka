# Examen tercer parcial: Kafka

Damián Vidales Hernández - IDIA 221

## Actividad 1: enriquecimiento de datos
- `productor_iot.py`: envía sensor y temperatura a `telemetria-iot` cada 2 s.
- `consumidor_iot.py`: agrega ubicación, responsable y hora, y guarda en MongoDB.

## Actividad 2: pipeline de dos topics
- `productor_sensor.py`: envía telemetría a `telemetria-bruta` cada segundo.
- `filtro_alertas.py`: republica en `alertas-criticas` las temperaturas > 30 °C.
- `consumidor_mongodb.py`: guarda las alertas en MongoDB.

## Actividad 3: Spark Structured Streaming
- `spark_conteo.py`: cuenta alertas por sensor cada 5 s.
- `spark_ventana.py`: temperatura media por sensor, ventana de 30 s cada 10 s.

## Cómo ejecutar
    docker compose up -d
    python3 -m venv venv && source venv/bin/activate
    pip install kafka-python-ng pymongo "pyspark>=4.1,<4.2"

Topics: telemetria-iot, telemetria-bruta, alertas-criticas.
Se usó Spark 4.1 (Scala 2.13) con Java 21.
