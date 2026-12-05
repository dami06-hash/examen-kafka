import pyspark
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, from_json, round, to_timestamp, window

spark = (SparkSession.builder
    .appName("VentanaAlertas")
    .master("local[2]")
    .config("spark.jars.packages",
            f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

esquema = "sensor_id STRING, temperatura DOUBLE, timestamp STRING"

alertas = (spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "alertas-criticas")
    .option("startingOffsets", "latest")
    .load()
    .select(from_json(col("value").cast("string"), esquema).alias("d"))
    .select("d.*")
    .withColumn("event_time", to_timestamp("timestamp")))

# Ventana de 30 s que avanza cada 10 s
media = (alertas
    .withWatermark("event_time", "30 seconds")
    .groupBy(window("event_time", "30 seconds", "10 seconds"), "sensor_id")
    .agg(round(avg("temperatura"), 2).alias("temp_media")))

(media.writeStream
    .outputMode("update")
    .format("console")
    .option("truncate", "false")
    .option("numRows", 50)
    .trigger(processingTime="10 seconds")
    .start()
    .awaitTermination())
