from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as spark_sum, round as spark_round, broadcast
import time

start_time = time.time()

# OPTIMIZATION 1: Reduce shuffle partitions
spark = SparkSession.builder \
    .appName("OptimizedElectionAnalysis") \
    .config("spark.sql.shuffle.partitions", "8") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

print("=" * 80)
print("OPTIMIZED VERSION")
print("=" * 80)

# OPTIMIZATION 2: Single read + cache
data_path = "/workspace/data/results_elections_rim_2019-2024.csv"

df = spark.read.csv(data_path, header=True, inferSchema=True).cache()

# Force materialization (important for cache)
df.count()

# TASK 1
votes_by_candidate = df.groupBy("candidate") \
    .agg(spark_sum("nb_votes").alias("total_votes")) \
    .orderBy(col("total_votes").desc())

votes_by_candidate.show(10, False)

# TASK 2
votes_by_wilaya = df.groupBy("wilaya") \
    .agg(spark_sum("nb_votes").alias("total_votes")) \
    .orderBy(col("total_votes").desc())

votes_by_wilaya.show(20, False)

# TASK 3 (reuse previous result → no recomputation)
top10 = votes_by_candidate.limit(10)
top10.show(10, False)

# TASK 4 (no repartition → avoid shuffle waste)
participation = df.groupBy("wilaya").agg(
    spark_sum("nb_votes").alias("votes"),
    spark_sum("registered_voters").alias("registered")
).withColumn(
    "rate",
    spark_round((col("votes") / col("registered")) * 100, 2)
).orderBy(col("rate").desc())

participation.show(20, False)

# TASK 5 (filter pushdown + broadcast join)
df_2019 = df.filter(col("year") == 2019) \
    .groupBy("candidate") \
    .agg(spark_sum("nb_votes").alias("votes_2019"))

df_2024 = df.filter(col("year") == 2024) \
    .groupBy("candidate") \
    .agg(spark_sum("nb_votes").alias("votes_2024"))

comparison = df_2019.join(
    broadcast(df_2024),
    "candidate",
    "outer"
).fillna(0).withColumn(
    "change",
    col("votes_2024") - col("votes_2019")
).orderBy(col("change").desc())

comparison.show(10, False)

# cleanup cache
df.unpersist()

end_time = time.time()

print("=" * 80)
print(f"OPTIMIZED EXECUTION TIME: {end_time - start_time:.2f} sec")
print("=" * 80)

spark.stop()

