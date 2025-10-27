from pyspark.sql import SparkSession
from pyspark.sql.functions import col, mean

spark = SparkSession.builder.appName("BatchProcessingRetail").getOrCreate()
df = spark.read.csv("data/sales_data.csv", header=True, inferSchema=True)
df_clean = df.dropna(subset=["Sales"]).filter(col("Sales") > 0)
df_clean.groupBy("Store").agg(mean("Sales").alias("Avg_Sales")).show(5)
df_clean.write.mode("overwrite").parquet("data/processed_sales.parquet")
spark.stop()
