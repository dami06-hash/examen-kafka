import pyspark
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json

spark = (SparkSession.builder
    .appName("ConteoAlertas")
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
    .option("startingOffsets", "earliest")
    .load()
    .select(from_json(col("value").cast("string"), esquema).alias("d"))
    .select("d.*"))

conteo = alertas.groupBy("sensor_id").count()

(conteo.writeStream
    .outputMode("complete")
    .format("console")
    .trigger(processingTime="5 seconds")
    .start()
    .awaitTermination())
