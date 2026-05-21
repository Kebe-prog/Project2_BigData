#!/usr/bin/env python3
"""
Processeur Spark Streaming pour la détection de fraude bancaire
Version qui fonctionne sans erreur
"""

import json
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

# ============ CONFIGURATION ============
KAFKA_BOOTSTRAP_SERVERS = 'kafka:9092'
KAFKA_INPUT_TOPIC = 'transactions'

# ============ SCHÉMA DES TRANSACTIONS ============
transaction_schema = StructType([
    StructField("transaction_id", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("sender_id", IntegerType(), True),
    StructField("sender_bank", StringType(), True),
    StructField("receiver_id", IntegerType(), True),
    StructField("receiver_bank", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("sender_balance_before", DoubleType(), True),
    StructField("receiver_balance_before", DoubleType(), True)
])

# ============ CRÉATION DE LA SESSION SPARK ============
def create_spark_session():
    spark = SparkSession.builder \
        .appName("BankingFraudDetection") \
        .config("spark.sql.streaming.checkpointLocation", "/workspace/checkpoints") \
        .config("spark.sql.shuffle.partitions", "4") \
        .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark

# ============ LECTURE DU FLUX KAFKA ============
def read_stream_from_kafka(spark):
    raw_stream = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
        .option("subscribe", KAFKA_INPUT_TOPIC) \
        .option("startingOffsets", "latest") \
        .option("failOnDataLoss", "false") \
        .load()
    
    # Décodage et ajout de la colonne event_time
    transactions = raw_stream \
        .select(from_json(col("value").cast("string"), transaction_schema).alias("data")) \
        .select("data.*") \
        .withColumn("event_time", to_timestamp(col("timestamp"))) \
        .withColumn("event_time", col("event_time")) \
        .filter(col("event_time").isNotNull())
    
    return transactions

# ============ STATISTIQUES EN TEMPS RÉEL ============
def compute_statistics(transactions):
    """
    Calcule les statistiques pour chaque utilisateur
    """
    # Données pour les senders avec event_time
    sent = transactions.select(
        col("event_time"),
        col("sender_id").alias("user_id"),
        col("amount").alias("amount_sent"),
        lit(0.0).alias("amount_received"),
        col("receiver_id").alias("counterparty"),
        lit("sent").alias("type")
    )
    
    # Données pour les receivers avec event_time
    received = transactions.select(
        col("event_time"),
        col("receiver_id").alias("user_id"),
        lit(0.0).alias("amount_sent"),
        col("amount").alias("amount_received"),
        col("sender_id").alias("counterparty"),
        lit("received").alias("type")
    )
    
    # Union
    all_stats = sent.union(received)
    
    # Agrégation par fenêtre de 10 secondes (pour test rapide)
    result = all_stats \
        .withWatermark("event_time", "5 seconds") \
        .groupBy(
            col("user_id"),
            window(col("event_time"), "10 seconds")
        ) \
        .agg(
            round(sum("amount_sent"), 2).alias("total_sent"),
            round(sum("amount_received"), 2).alias("total_received"),
            round(avg("amount_sent"), 2).alias("avg_sent"),
            round(avg("amount_received"), 2).alias("avg_received"),
            count(when(col("type") == "sent", 1)).alias("tx_sent"),
            count(when(col("type") == "received", 1)).alias("tx_received")
        )
    
    return result

# ============ AFFICHAGE CONSOLE ============
def console_output(statistics):
    query = statistics \
        .writeStream \
        .outputMode("append") \
        .format("console") \
        .option("truncate", False) \
        .trigger(processingTime="5 seconds") \
        .start()
    return query

# ============ MAIN ============
def main():
    print("=" * 60)
    print("🚀 Démarrage du processeur Spark Streaming")
    print("=" * 60)
    
    spark = create_spark_session()
    transactions = read_stream_from_kafka(spark)
    stats = compute_statistics(transactions)
    query = console_output(stats)
    
    print("✅ Streaming démarré! En attente des transactions...")
    query.awaitTermination()

if __name__ == "__main__":
    main()