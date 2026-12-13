from pyspark.sql import SparkSession
from pyspark.ml import Pipeline
from pyspark.ml.feature import (StringIndexer, Tokenizer, StopWordsRemover,
                                CountVectorizer, IDF)
from pyspark.ml.classification import NaiveBayes
from pyspark.ml.evaluation import MulticlassClassificationEvaluator
from preprocess import clean

spark = SparkSession.builder.appName("TrainSpamModel").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = spark.read.csv("data/emails.csv", header=True, inferSchema=True)
df = clean(df)

indexer = StringIndexer(inputCol="label", outputCol="label_idx")
tokenizer = Tokenizer(inputCol="text", outputCol="words")
remover = StopWordsRemover(inputCol="words", outputCol="filtered")
cv = CountVectorizer(inputCol="filtered", outputCol="tf", vocabSize=5000, minDF=2)
idf = IDF(inputCol="tf", outputCol="features")
nb = NaiveBayes(featuresCol="features", labelCol="label_idx", modelType="multinomial")

pipeline = Pipeline(stages=[indexer, tokenizer, remover, cv, idf, nb])

train, test = df.randomSplit([0.8, 0.2], seed=42)
print("Train:", train.count(), " Test:", test.count())

model = pipeline.fit(train)
pred = model.transform(test)

acc = MulticlassClassificationEvaluator(labelCol="label_idx", predictionCol="prediction",
                                        metricName="accuracy").evaluate(pred)
f1 = MulticlassClassificationEvaluator(labelCol="label_idx", predictionCol="prediction",
                                       metricName="f1").evaluate(pred)

# Recall de la classe Spam
spam_idx = float(model.stages[0].labels.index("Spam"))
rec_spam = MulticlassClassificationEvaluator(labelCol="label_idx", predictionCol="prediction",
                                             metricName="recallByLabel",
                                             metricLabel=spam_idx).evaluate(pred)
print(f"Accuracy = {acc:.4f} | F1-score = {f1:.4f} | Recall(Spam) = {rec_spam:.4f}")

model.write().overwrite().save("model/spam_pipeline")
print("Modèle sauvegardé dans model/spam_pipeline")