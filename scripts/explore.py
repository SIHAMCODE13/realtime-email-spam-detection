from pyspark.sql import SparkSession
from preprocess import clean

spark = SparkSession.builder.appName("Explore").getOrCreate()
df = spark.read.csv("data/emails.csv", header=True, inferSchema=True)
df.printSchema()
df.groupBy("label").count().show()
clean(df).select("id", "text", "label").show(5, truncate=80)