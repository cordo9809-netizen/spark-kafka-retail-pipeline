from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, avg
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

spark = SparkSession.builder.appName("StreamingSalesProcessor").getOrCreate()
schema = StructType([
    StructField("store", StringType()),
    StructField("sales", DoubleType()),
    StructField("timestamp", StringType())
])
df_stream = spark.readStream.format("kafka")     .option("kafka.bootstrap.servers", "localhost:9092")     .option("subscribe", "ventas_tiempo_real")     .load()
sales_df = df_stream.select(from_json(col("value").cast("string"), schema).alias("data")).select("data.*")
agg_df = sales_df.groupBy("store").agg(avg("sales").alias("avg_sales"))
query = agg_df.writeStream.outputMode("complete").format("console").start()
query.awaitTermination()
