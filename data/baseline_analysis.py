from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as spark_sum, round as spark_round
import time

start_time = time.time()

spark = SparkSession.builder \
    .appName("BaselineElectionAnalysis") \
    .config("spark.sql.shuffle.partitions", "200") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

data_path = "/workspace/data/results_elections_rim_2019-2024.csv"

print("="*80)
print("BASELINE VERSION")
print("="*80)

# Task 1
df1 = spark.read.csv(data_path, header=True, inferSchema=True)
votes_by_candidate = df1.groupBy("candidate") \
    .agg(spark_sum("nb_votes").alias("total_votes")) \
    .orderBy(col("total_votes").desc())
votes_by_candidate.show(10, False)

# Task 2
df2 = spark.read.csv(data_path, header=True, inferSchema=True)
votes_by_wilaya = df2.groupBy("wilaya") \
    .agg(spark_sum("nb_votes").alias("total_votes")) \
    .orderBy(col("total_votes").desc())
votes_by_wilaya.show()

# Task 3
df3 = spark.read.csv(data_path, header=True, inferSchema=True)
top10 = df3.groupBy("candidate") \
    .agg(spark_sum("nb_votes").alias("total_votes")) \
    .orderBy(col("total_votes").desc()) \
    .limit(10)
top10.show()

# Task 4
df4 = spark.read.csv(data_path, header=True, inferSchema=True)
df4 = df4.repartition(100)

participation = df4.groupBy("wilaya").agg(
    spark_sum("nb_votes").alias("votes"),
    spark_sum("registered_voters").alias("registered")
).withColumn(
    "rate",
    spark_round((col("votes") / col("registered")) * 100, 2)
).orderBy(col("rate").desc())

participation.show()

# Task 5
df_2019 = spark.read.csv(data_path, header=True, inferSchema=True) \
    .filter(col("year") == 2019) \
    .groupBy("candidate") \
    .agg(spark_sum("nb_votes").alias("votes_2019"))

df_2024 = spark.read.csv(data_path, header=True, inferSchema=True) \
    .filter(col("year") == 2024) \
    .groupBy("candidate") \
    .agg(spark_sum("nb_votes").alias("votes_2024"))

comparison = df_2019.join(df_2024, "candidate", "outer") \
    .fillna(0) \
    .withColumn("change", col("votes_2024") - col("votes_2019")) \
    .orderBy(col("change").desc())

comparison.show()

end_time = time.time()
print(f"Baseline Execution Time: {end_time-start_time:.2f} sec")

spark.stop()
