# ================================
# Crop Trend Detection using PySpark
# ================================

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, expr

# -------------------------------
# Step 1: Create Spark Session
# -------------------------------
spark = SparkSession.builder \
    .appName("Crop Trend Detection") \
    .getOrCreate()

# -------------------------------
# Step 2: Load CSV Data
# -------------------------------
# 👉 Put your dataset file path here
file_path = "/home/hduser/bigDataToolsProject/Crop_data.csv"

df = spark.read.csv(file_path, header=True, inferSchema=True)

print("==== Original Data ====")
df.show()

# -------------------------------
# Step 3: Filter Total Rows Only
# -------------------------------
df_total = df.filter(col("Season") == "Total")

print("==== Filtered Total Data ====")
df_total.show()

# -------------------------------
# Step 4: Select Production Columns
# -------------------------------
df_trend = df_total.select(
    "Crop",
    col("Production-2021-22").alias("P1"),
    col("Production-2022-23").alias("P2"),
    col("Production-2023-24").alias("P3"),
    col("Production-2024-25").alias("P4"),
    col("Production-2025-26").alias("P5")
)

# -------------------------------
# Step 5: Basic Trend Detection
# -------------------------------
df_trend = df_trend.withColumn(
    "Trend",
    when(col("P5") > col("P1"), "Increasing")
    .when(col("P5") < col("P1"), "Decreasing")
    .otherwise("Stable")
)

# -------------------------------
# Step 6: Year-by-Year Growth
# -------------------------------
df_trend = df_trend.withColumn("Growth_22_23", col("P2") - col("P1")) \
                   .withColumn("Growth_23_24", col("P3") - col("P2")) \
                   .withColumn("Growth_24_25", col("P4") - col("P3")) \
                   .withColumn("Growth_25_26", col("P5") - col("P4"))

# -------------------------------
# Step 7: Average Growth
# -------------------------------
df_trend = df_trend.withColumn(
    "Avg_Growth",
    expr("(Growth_22_23 + Growth_23_24 + Growth_24_25 + Growth_25_26) / 4")
)

# -------------------------------
# Step 8: Smart Trend Classification
# -------------------------------
df_trend = df_trend.withColumn(
    "Smart_Trend",
    when(col("Avg_Growth") > 0, "Strong Growth")
    .when(col("Avg_Growth") < 0, "Declining")
    .otherwise("Stable")
)

# -------------------------------
# Step 9: Final Output
# -------------------------------
print("==== Final Trend Analysis ====")

df_trend.select(
    "Crop",
    "P1", "P5",
    "Trend",
    "Avg_Growth",
    "Smart_Trend"
).show()

# -------------------------------
# Step 10: Save Output
# -------------------------------
df_trend.write.csv("output_trend", header=True, mode="overwrite")

print("✅ Trend Detection Completed Successfully!")

# -------------------------------
# Stop Spark
# -------------------------------
spark.stop()
