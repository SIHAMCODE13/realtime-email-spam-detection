from pyspark.sql import functions as F

def clean(df):
    """Supprime les nulls, concatène sujet+contenu, minuscules, supprime ponctuation."""
    df = df.dropna(subset=["subject", "content"])
    df = df.withColumn("text", F.concat_ws(" ", F.col("subject"), F.col("content")))
    df = df.withColumn("text", F.lower(F.col("text")))
    df = df.withColumn("text", F.regexp_replace("text", r"[^a-z0-9\s]", " "))
    df = df.withColumn("text", F.trim(F.regexp_replace("text", r"\s+", " ")))
    return df