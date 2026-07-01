from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import *

from pyspark.ml.feature import StringIndexer, VectorAssembler
from pyspark.ml.regression import GBTRegressor
from pyspark.ml import Pipeline

# -------------------------------
# 1. Start Spark Session
# -------------------------------
spark = SparkSession.builder \
    .appName("Crop Streaming ML Project") \
    .getOrCreate()

# -------------------------------
# 2. Define Schema
# -------------------------------
schema = StructType([
    StructField("Crop", StringType()),
    StructField("Season", StringType()),
    StructField("Area-2021-22", DoubleType()),
    StructField("Area-2022-23", DoubleType()),
    StructField("Area-2023-24", DoubleType()),
    StructField("Area-2024-25", DoubleType()),
    StructField("Production-2021-22", DoubleType()),
    StructField("Production-2022-23", DoubleType()),
    StructField("Production-2023-24", DoubleType()),
    StructField("Production-2024-25", DoubleType()),
    StructField("Production-2025-26", DoubleType())
])

# -------------------------------
# 3. Read Kafka Stream
# -------------------------------
kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "crop_topic") \
    .load()

json_df = kafka_df.selectExpr("CAST(value AS STRING)")

data = json_df.select(
    from_json(col("value"), schema).alias("data")
).select("data.*")

# -------------------------------
# 4. FEATURE ENGINEERING
# -------------------------------
crop_indexer = StringIndexer(inputCol="Crop", outputCol="CropIndex")
season_indexer = StringIndexer(inputCol="Season", outputCol="SeasonIndex")

assembler = VectorAssembler(
    inputCols=[
        "CropIndex", "SeasonIndex",
        "Area-2021-22", "Area-2022-23",
        "Area-2023-24", "Area-2024-25",
        "Production-2021-22",
        "Production-2022-23",
        "Production-2023-24",
        "Production-2024-25"
    ],
    outputCol="features"
)

# -------------------------------
# 5. TRAIN MODEL (BATCH)
# -------------------------------
batch_df = spark.read.csv(
    "All-India_-Crop-wise-Area,-Production-&-Yield.csv",
    header=True,
    inferSchema=True
).dropna()

gbt = GBTRegressor(
    featuresCol="features",
    labelCol="Production-2025-26",
    maxIter=50
)

pipeline = Pipeline(stages=[
    crop_indexer,
    season_indexer,
    assembler,
    gbt
])

model = pipeline.fit(batch_df)

# -------------------------------
# 6. APPLY MODEL ON STREAM
# -------------------------------
predictions = model.transform(data)

result = predictions.select(
    "Crop",
    "Season",
    "Production-2025-26",
    "prediction"
)

# -------------------------------
# 7. OUTPUT (Choose ONE)
# -------------------------------

# ✅ OPTION 1: Console
query = result.writeStream \
    .outputMode("append") \
    .format("console") \
    .start()

# ✅ OPTION 2: File (Uncomment if needed)
"""
query = result.writeStream \
    .outputMode("append") \
    .format("csv") \
    .option("path", "output/") \
    .option("checkpointLocation", "checkpoint/") \
    .start()
"""

query.awaitTermination()
