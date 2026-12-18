#!/usr/bin/env python3
"""
Partie 5 : Pipeline de production Spark-Kafka - Projet Pedali.ma
Écosystème Big Data 2 - 5ème année EMSI

Ce script implémente l'intégralité de la Partie 5 du cahier des charges :
1. Nettoyage et dédoublonnage : dropDuplicates(["trip_id", "status"]) combiné
   au watermark de 10 minutes sur event_time
2. Enrichissement : jointure stream-statique avec le référentiel stations
   (quartier + type de zone de la station de départ) et colonne trip_band
   calculée par when/otherwise (plus performant qu'une UDF, cf. Partie 3)
3. Sink Silver : flux enrichi en Parquet dans lake/silver/trips_clean/,
   partitionné par city et date (checkpoint dédié)
4. Fenêtrage par ville sur event_time (watermark 10 min) :
   - tumbling 10 min : trajets ENDED, CA, durée moyenne
   - sliding 10 min / slide 5 min : taux de pannes et d'annulation
   - session 5 min par user_id : durée de session et nb de trajets
5. Sink Gold : KPI tumbling en Delta Lake dans lake/gold/kpi_city_10min/
6. Relecture batch de la table Delta + DESCRIBE HISTORY
"""

import time
import argparse
import findspark
findspark.init("/opt/spark")

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType, TimestampType
)
from pyspark.sql.functions import (
    from_json, col, count, sum as spark_sum, avg, when, lit, window, session_window,
    to_date
)


def build_session():
    return SparkSession.builder \
        .master("spark://spark-master:7077") \
        .appName("Pedali-Partie5-Pipeline") \
        .config("spark.driver.host", "jupyter") \
        .config("spark.driver.bindAddress", "0.0.0.0") \
        .config("spark.ui.port", "4040") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .config("spark.sql.shuffle.partitions", "8") \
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


def enriched_stream(df_raw):
    """Kafka -> JSON typé -> watermark -> dédoublonnage -> enrichissement."""
    df = df_raw.select(
        from_json(col("value").cast("string"), trips_schema()).alias("e")
    ).select("e.*") \
      .withWatermark("event_time", "10 minutes") \
      .dropDuplicates(["trip_id", "status"])

    # Référentiel stations (stream-statique, ~400 lignes -> broadcast join)
    stations = df.sparkSession.read.json(
        "s3a://lake/bronze/reference/stations.json"
    ).select("station_id", "neighborhood", "zone_type") \
        .select("station_id", "neighborhood", "zone_type") \
        .dropDuplicates(["station_id"])

    df = df.join(stations, col("start_station") == col("station_id"), "left") \
        .drop("station_id") \
        .withColumn(
            "trip_band",
            when(col("duration_s") < 600, lit("court"))
            .when(col("duration_s") <= 1800, lit("moyen"))
            .when(col("duration_s") > 1800, lit("long"))
        ) \
        .withColumn("date", to_date(col("event_time")))

    return df


def tumbling_kpi(df):
    """Fenêtre tumbling 10 min par ville : trajets ENDED, CA, durée moyenne."""
    return df.filter(col("status") == "ENDED") \
        .groupBy(col("city"), window(col("event_time"), "10 minutes").alias("win")) \
        .agg(
            count("*").alias("n_trips"),
            spark_sum("price_mad").alias("ca_mad"),
            avg("duration_s").alias("avg_duration_s"),
        )


def sliding_rates(df):
    """Fenêtre sliding 10 min / slide 5 min par ville : taux pannes/annulations."""
    return df.groupBy(
        col("city"),
        window(col("event_time"), "10 minutes", "5 minutes").alias("win")
    ).agg(
        count("*").alias("total"),
        spark_sum(when(col("status") == "FAULT_REPORTED", 1).otherwise(0)).alias("n_faults"),
        spark_sum(when(col("status") == "CANCELLED", 1).otherwise(0)).alias("n_cancelled"),
    ).withColumn("fault_rate", col("n_faults") / col("total")) \
     .withColumn("cancel_rate", col("n_cancelled") / col("total")) \
     .select("city", "win", "total", "n_faults", "n_cancelled",
             "fault_rate", "cancel_rate")


def main():
    parser = argparse.ArgumentParser(description="Partie 5 - Pipeline production Pedali.ma")
    parser.add_argument("--duration", type=int, default=180,
                        help="Durée d'exécution du streaming en secondes (défaut: 180)")
    parser.add_argument("--bootstrap", type=str, default="kafka:29092",
                        help="Bootstrap servers Kafka (défaut: kafka:29092)")
    parser.add_argument("--topic", type=str, default="trips",
                        help="Topic Kafka source (défaut: trips)")
    args = parser.parse_args()

    print("=" * 78)
    print("PARTIE 5 : PIPELINE DE PRODUCTION SPARK-KAFKA - PEDALI.MA")
    print("=" * 78)

    spark = build_session()
    spark.sparkContext.setLogLevel("WARN")
    print(f"  * Spark Version       : {spark.version}")
    print(f"  * Master              : {spark.sparkContext.master}")
    print(f"  * Application Name    : {spark.sparkContext.appName}")

    # =========================================================================
    # SOURCE : lecture du topic Kafka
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

    # =========================================================================
    # TRANSFORMATIONS : parse -> watermark -> dedup -> enrichissement
    # =========================================================================
    df_events = enriched_stream(df_raw)
    print("\n[INFO] Flux enrichi : watermark 10 min + dropDuplicates(trip_id,status) "
          "+ join stations (quartier, zone_type) + trip_band + date")

    # =========================================================================
    # REQUÊTE 1 : Sink Silver Parquet (partitionné city/date)
    # =========================================================================
    print("\n[INFO] Requête 1 : Silver -> s3a://lake/silver/trips_clean/ "
          "(Parquet, partition city/date)...")
    q_silver = df_events.writeStream \
        .outputMode("append") \
        .format("parquet") \
        .option("path", "s3a://lake/silver/trips_clean/") \
        .partitionBy("city", "date") \
        .option("checkpointLocation", "s3a://lake/checkpoints/p5_silver_trips_clean") \
        .trigger(processingTime="10 seconds") \
        .start()

    # =========================================================================
    # REQUÊTE 2 : Fenêtre tumbling 10 min -> console + Gold Delta Lake
    # =========================================================================
    print("\n[INFO] Requête 2 : KPI tumbling 10 min par ville "
          "(console + Delta Lake gold)...")
    df_tumbling = tumbling_kpi(df_events)

    q_tumbling_console = df_tumbling.writeStream \
        .outputMode("append") \
        .format("console") \
        .option("truncate", "false") \
        .option("checkpointLocation",
                "s3a://lake/checkpoints/p5_tumbling_console") \
        .trigger(processingTime="10 seconds") \
        .start()

    q_gold = df_tumbling.writeStream \
        .outputMode("append") \
        .format("delta") \
        .option("path", "s3a://lake/gold/kpi_city_10min/") \
        .option("checkpointLocation", "s3a://lake/checkpoints/p5_gold_kpi_delta") \
        .trigger(processingTime="10 seconds") \
        .start()

    # =========================================================================
    # REQUÊTE 3 : Fenêtre sliding 10 min / slide 5 min -> console
    # =========================================================================
    print("\n[INFO] Requête 3 : taux pannes/annulations "
          "(sliding 10 min, slide 5 min, console)...")
    q_sliding = sliding_rates(df_events).writeStream \
        .outputMode("append") \
        .format("console") \
        .option("truncate", "false") \
        .option("checkpointLocation", "s3a://lake/checkpoints/p5_sliding_console") \
        .trigger(processingTime="10 seconds") \
        .start()

    # =========================================================================
    # REQUÊTE 4 : Fenêtre session 5 min par user_id -> console
    # =========================================================================
    print("\n[INFO] Requête 4 : sessions utilisateurs "
          "(session_window 5 min, console)...")
    from pyspark.sql.functions import min as spark_min, max as spark_max
    df_session = df_events.groupBy(
        session_window(col("event_time"), "5 minutes").alias("session"),
        col("user_id")
    ).agg(
        count("*").alias("n_trips"),
        ((spark_max("event_time").cast("long")
          - spark_min("event_time").cast("long")) / 60).alias("session_duration_min"),
    )

    q_session = df_session.writeStream \
        .outputMode("append") \
        .format("console") \
        .option("truncate", "false") \
        .option("checkpointLocation", "s3a://lake/checkpoints/p5_session_console") \
        .trigger(processingTime="10 seconds") \
        .start()

    print("\n[INFO] Les 5 requêtes streaming sont actives (Silver, tumbling, "
          "Gold Delta, sliding, session).")
    print(f"[INFO] Durée d'observation : {args.duration} secondes "
          "(producteur : producer.py --mode kafka --rate 20 en parallèle).")
    print("=" * 78)

    try:
        time.sleep(args.duration)
    except KeyboardInterrupt:
        print("\n[INFO] Interruption clavier détectée.")

    print("\n[INFO] Arrêt propre des requêtes streaming...")
    queries = [
        ("silver parquet", q_silver),
        ("tumbling console", q_tumbling_console),
        ("gold delta", q_gold),
        ("sliding console", q_sliding),
        ("session console", q_session),
    ]
    for name, q in queries:
        try:
            q.stop()
            print(f"  * Requête '{name}' arrêtée (dernière progression ci-dessous).")
            print(q.lastProgress)
        except Exception as exc:
            print(f"  * Erreur à l'arrêt de '{name}' : {exc}")

    # =========================================================================
    # LECTURE BATCH DE LA TABLE DELTA GOLD + HISTORIQUE
    # =========================================================================
    print("\n[INFO] Relecture batch de la table Delta Gold "
          "s3a://lake/gold/kpi_city_10min/ ...")
    try:
        gold = spark.read.format("delta").load("s3a://lake/gold/kpi_city_10min/")
        print(f"  * {gold.count()} lignes dans la table Gold.")
        gold.orderBy("win").show(20, truncate=False)

        try:
            from delta.tables import DeltaTable
            DeltaTable.forPath(spark, "s3a://lake/gold/kpi_city_10min/") \
                .history().show(truncate=False)
        except Exception:
            spark.sql(
                "DESCRIBE HISTORY delta.`s3a://lake/gold/kpi_city_10min/`"
            ).show(truncate=False)
    except Exception as exc:
        print(f"  * Table Gold Delta vide ou illisible : {exc}")

    spark.stop()
    print("[INFO] Partie 5 terminée avec succès !")


if __name__ == "__main__":
    main()
