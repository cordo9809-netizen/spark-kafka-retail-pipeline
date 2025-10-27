# Proyecto Big Data: Procesamiento Batch y Streaming con Apache Spark y Kafka
Descripción General

Este proyecto implementa una aplicación de análisis de datos de ventas en un entorno Big Data, utilizando Apache Spark para el procesamiento batch y Spark Streaming junto con Apache Kafka para el procesamiento en tiempo real.

El objetivo es demostrar la capacidad de una arquitectura moderna de análisis de datos para:

Ingerir datos desde diferentes fuentes.

Realizar limpieza, transformación y agregación.

Analizar los datos tanto históricos (batch) como en tiempo real (streaming).

Visualizar métricas agregadas y resultados procesados.

Arquitectura del Sistema

El flujo general de la solución es el siguiente:

Kafka Producer: Genera y envía mensajes con datos de ventas simulados a un tópico de Kafka.

Kafka Broker: Gestiona los mensajes en cola y los pone a disposición de los consumidores.

Spark Streaming: Consume los datos en tiempo real desde Kafka, los transforma y calcula métricas como ventas totales y promedio.

Spark Batch Processing: Carga los datos históricos desde archivos CSV/JSON (u HDFS), aplica limpieza y transformación, y genera resultados agregados.

HDFS o Sistema de Archivos: Almacena los resultados procesados.

Visualización: Los resultados se muestran mediante gráficos o métricas de consola.

Diagrama conceptual (simulado):

[ Kafka Producer ] → [ Kafka Broker ] → [ Spark Streaming ]
                                     ↘ [ Spark Batch ] → [ Resultados / Visualización ]

Componentes Principales del Código
1. Configuración de Kafka

Se crea un productor (producer.py) que genera registros JSON simulando transacciones de ventas.

Cada mensaje contiene:

{
  "id_venta": 12345,
  "producto": "Laptop",
  "cantidad": 2,
  "precio": 3500,
  "fecha": "2025-10-26 15:00:00"
}

2. Procesamiento Batch con Spark

Archivo: spark_batch_processing.py

Carga un conjunto de datos histórico desde un archivo CSV o JSON.

Limpia valores nulos y elimina duplicados.

Calcula métricas agregadas (por ejemplo, total de ventas por producto o región).

Guarda los resultados en formato Parquet o CSV.

Ejemplo de código clave:

df = spark.read.csv("data/ventas_historicas.csv", header=True, inferSchema=True)
df_clean = df.dropna().dropDuplicates()
df_grouped = df_clean.groupBy("producto").agg(F.sum("precio").alias("total_ventas"))
df_grouped.show()

3. Procesamiento en Tiempo Real (Streaming)

Archivo: spark_streaming_kafka.py

Conecta Spark Streaming a Kafka mediante el conector spark-sql-kafka.

Procesa los mensajes en microbatches (por ejemplo, cada 5 segundos).

Convierte los datos JSON en un DataFrame y calcula métricas agregadas.

Muestra resultados actualizados en consola o los guarda en un archivo.

Ejemplo de código clave:

stream_df = spark.readStream.format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "ventas_topic") \
    .load()

ventas = stream_df.selectExpr("CAST(value AS STRING)")
ventas_json = ventas.select(from_json(col("value"), schema).alias("data")).select("data.*")

resultados = ventas_json.groupBy("producto").agg(sum("precio").alias("total_ventas"))
query = resultados.writeStream.outputMode("complete").format("console").start()
query.awaitTermination()

Ejecución del Proyecto
Requisitos Previos

Python 3.8 o superior

Apache Spark 3.4+

Apache Kafka 3.0+

Java 8 o superior

Librerías:

pip install pyspark kafka-python pandas

Pasos de Ejecución

Iniciar Zookeeper y Kafka Broker

.\bin\windows\zookeeper-server-start.bat .\config\zookeeper.properties
.\bin\windows\kafka-server-start.bat .\config\server.properties


Crear un tópico en Kafka

.\bin\windows\kafka-topics.bat --create --topic ventas_topic --bootstrap-server localhost:9092


Ejecutar el productor Kafka

python producer.py


Ejecutar el procesamiento streaming

spark-submit spark_streaming_kafka.py


Ejecutar el procesamiento batch (opcional)

spark-submit spark_batch_processing.py

Resultados Esperados
🔹 Ejemplo de salida en consola de Spark Streaming:
-------------------------------------------
Batch: 3
-------------------------------------------
| producto  | total_ventas |
|------------|--------------|
| Laptop     | 10500        |
| Monitor    | 4600         |
| Teclado    | 3200         |
-------------------------------------------

🔹 Visualización (simulada):

📊 Gráfico de evolución de ventas por tiempo
📉 Métricas agregadas de flujos en tiempo real
📦 Visualización de datos almacenados en Spark/HDFS
