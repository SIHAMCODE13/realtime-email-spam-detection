from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, IntegerType, StringType
from pyspark.ml import PipelineModel
from pyspark.ml.feature import IndexToString
from preprocess import clean

spark = SparkSession.builder.appName("SpamStreaming").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("id", IntegerType()),
    StructField("subject", StringType()),
    StructField("content", StringType()),
    StructField("date", StringType()),
])

# Modèle entraîné
model = PipelineModel.load("/opt/tp/model/spam_pipeline")
labels = model.stages[0].labels
to_label = IndexToString(inputCol="prediction", outputCol="predicted_label", labels=labels)

# Lecture du flux Kafka (depuis le conteneur : kafka:29092 ; depuis l'hôte : localhost:9092)
raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:29092")
       .option("subscribe", "emails")
       .option("startingOffsets", "earliest")
       .load())

emails = (raw.select(F.from_json(F.col("value").cast("string"), schema).alias("e"))
             .select("e.*"))

def process_batch(batch_df, batch_id):
    if batch_df.rdd.isEmpty():
        return
    df = clean(batch_df).withColumn("label", F.lit(Ham := "Ham"))  # colonne factice pour StringIndexer
    pred = to_label.transform(model.transform(df))
    out = pred.select("id", "subject", "content",
                      F.col("predicted_label").alias("prediction"))
    print(f"=== Batch {batch_id} ===")
    out.show(truncate=60)
    out.write.mode("append").option("header", True).csv("/opt/tp/data/streaming_output")

query = (emails.writeStream
         .foreachBatch(process_batch)
         .option("checkpointLocation", "/opt/tp/checkpoint/spam")
         .start())
query.awaitTermination()