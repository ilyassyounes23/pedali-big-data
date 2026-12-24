#!/usr/bin/env python3
"""
Partie 4 : Structured Streaming depuis Kafka - Projet Pedali.ma
Écosystème Big Data 2 - 5ème année EMSI

Ce script implémente l'intégralité de la Partie 4 du cahier des charges :
1. Lecture du topic Kafka 'trips' avec spark.readStream.format("kafka")
2. Conversion de la colonne value (binaire) en colonnes typées via from_json
   avec le schéma StructType de la Partie 3 (event_time en TimestampType)
3. Sink console brut (outputMode append) pour visualiser le micro-batch
4. Écriture parallèle du flux brut JSON dans lake/bronze/trips_raw/
   avec un checkpoint dédié (sink fichiers)
5. Agrégation nombre de trajets par ville et par statut
   (outputMode complete, console)
6. Watermark de 10 minutes sur event_time pour tolérer les événements en retard
"""

import time
import argparse
import findspark
findspark.init("/opt/spark")

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType, TimestampType
)
from pyspark.sql.functions import from_json, col, count, window


def build_session():
    return SparkSession.builder \
        .master("spark://spark-master:7077") \
        .appName("Pedali-Partie4-Streaming") \
        .config("spark.driver.host", "jupyter") \
        .config("spark.driver.bindAddress", "0.0.0.0") \
        .config("spark.ui.port", "4040") \
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin") \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .getOrCreate()


def trips_schema():
    return StructType([
        StructField("trip_id", StringType(), False),
        StructField("user_id", StringType(), False),
        StructField("vehicle_id", StringType(), False),
        StructField("vehicle_type", StringType(), False),
        StructField("start_station", StringType(), False),
        StructField("end_station", StringType(), True),
        StructField("city", StringType(), False),
        StructField("status", StringType(), False),
        StructField("duration_s", IntegerType(), True),
        StructField("distance_km", DoubleType(), True),
        StructField("battery_pct", IntegerType(), True),
        StructField("price_mad", DoubleType(), True),
        StructField("event_time", TimestampType(), False),
    ])


def main():
    parser = argparse.ArgumentParser(description="Partie 4 - Structured Streaming Pedali.ma")
    parser.add_argument("--duration", type=int, default=120,
                        help="Durée d'exécution du streaming en secondes (défaut: 120)")
    parser.add_argument("--bootstrap", type=str, default="kafka:29092",
                        help="Bootstrap servers Kafka (défaut: kafka:29092)")
    parser.add_argument("--topic", type=str, default="trips",
                        help="Topic Kafka source (défaut: trips)")
    args = parser.parse_args()

    print("=" * 75)
    print("PARTIE 4 : STRUCTURED STREAMING DEPUIS KAFKA - PEDALI.MA")
    print("=" * 75)

    spark = build_session()
    spark.sparkContext.setLogLevel("WARN")
    print(f"  * Spark Version       : {spark.version}")
    print(f"  * Master              : {spark.sparkContext.master}")
    print(f"  * Application Name    : {spark.sparkContext.appName}")

    # =========================================================================
    # LECTURE DU FLUX KAFKA (table infinie : source -> transformation -> sink)
    # =========================================================================
    print(f"\n[INFO] Lecture du topic Kafka '{args.topic}' "
          f"(bootstrap: {args.bootstrap}, startingOffsets: latest)...")
    df_raw = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", args.bootstrap) \
        .option("subscribe", args.topic) \
        .option("startingOffsets", "latest") \
        .option("failOnDataLoss", "false") \
        .load()

    print(f"  * Schéma Kafka lu : {df_raw.schema.simpleString()}")

    # =========================================================================
    # REQUÊTE 1 : Sink console du flux brut JSON (outputMode append)
    # =========================================================================
    print("\n[INFO] Requête 1 : affichage console du flux brut (append, micro-batch 10s)...")
    df_json = df_raw.selectExpr("CAST(value AS STRING) AS json_line")
    q_console = df_json.writeStream \
        .outputMode("append") \
        .format("console") \
        .option("truncate", "false") \
        .trigger(processingTime="10 seconds") \
        .start()

    # =========================================================================
    # REQUÊTE 2 : Écriture du flux brut JSON dans lake/bronze/trips_raw/
    # =========================================================================
    print("\n[INFO] Requête 2 : écriture Bronze brute -> s3a://lake/bronze/trips_raw/ ...")
    q_bronze = df_json.writeStream \
        .outputMode("append") \
        .format("text") \
        .option("path", "s3a://lake/bronze/trips_raw/") \
        .option("checkpointLocation", "s3a://lake/checkpoints/bronze_trips_raw") \
        .trigger(processingTime="10 seconds") \
        .start()

    # =========================================================================
    # REQUÊTE 3 : Parsing JSON + Watermark + agrégation par ville/statut
    # =========================================================================
    print("\n[INFO] Requête 3 : from_json + watermark 10 min + count par ville/statut "
          "(complete, console)...")
    df_events = df_raw.select(from_json(col("value").cast("string"), trips_schema()).alias("e")) \
        .select("e.*") \
        .withWatermark("event_time", "10 minutes")

    df_counts = df_raw.select(from_json(col("value").cast("string"), trips_schema()).alias("e")) \
        .select("e.*") \
        .groupBy("city", "status") \
        .count()

    q_counts = df_counts.writeStream \
        .outputMode("complete") \
        .format("console") \
        .option("truncate", "false") \
        .trigger(processingTime="10 seconds") \
        .start()

    # Démonstration du watermark : agrégation fenêtrée sur event_time, mode update.
    # (En mode complete, Spark conserve tout l'état et le watermark est sans effet.)
    q_late = df_events \
        .groupBy(window(col("event_time"), "1 minute"), col("city")) \
        .count() \
        .writeStream \
        .outputMode("update") \
        .format("console") \
        .option("truncate", "false") \
        .trigger(processingTime="10 seconds") \
        .start()

    print("\n[INFO] Les 4 requêtes streaming sont actives.")
    print(f"[INFO] Durée d'observation : {args.duration} secondes "
          f"(lancez 'producer.py --mode kafka --rate 20' en parallèle).")
    print("=" * 75)

    try:
        time.sleep(args.duration)
    except KeyboardInterrupt:
        print("\n[INFO] Interruption clavier détectée.")

    dropped = sum(op.get("numRowsDroppedByWatermark", 0)
                  for p in q_late.recentProgress for op in p["stateOperators"])
    print(f"[WATERMARK] Lignes écartées car trop en retard : {dropped}")

    print("\n[INFO] Arrêt propre des requêtes streaming...")
    for name, q in [("console brut", q_console),
                    ("bronze s3a", q_bronze),
                    ("counts complete", q_counts),
                    ("watermark update", q_late)]:
        try:
            q.stop()
            print(f"  * Requête '{name}' arrêtée (dernière progression ci-dessous).")
            print(q.lastProgress)
        except Exception as exc:
            print(f"  * Erreur à l'arrêt de '{name}' : {exc}")

    spark.stop()
    print("[INFO] Partie 4 terminée avec succès !")


if __name__ == "__main__":
    main()
