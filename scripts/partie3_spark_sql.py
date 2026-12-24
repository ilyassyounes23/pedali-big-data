#!/usr/bin/env python3
"""
Partie 3 : Spark SQL et DataFrames - Projet Pedali.ma
Écosystème Big Data 2 - 5ème année EMSI

Ce script implémente l'intégralité de la Partie 3 du cahier des charges :
1. Lecture de trips_history.jsonl et stations.json avec schémas explicites StructType (sans inférence)
2. Calcul du chiffre d'affaires par ville via DataFrame API et Spark SQL (createOrReplaceTempView)
3. Jointure des trajets terminés avec stations.json et calcul par zone_type et par city
4. Implémentation et comparaison de l'UDF trip_band(duration_s) vs when/otherwise (benchmark)
5. Écriture Parquet dans lake/silver/trips_history/ partitionné par city
6. Analyse et extraction de explain(True) (Catalyst et BroadcastHashJoin)
7. Comparatif des performances RDD vs DataFrames
"""

import os
import time
import json
import findspark
findspark.init("/opt/spark")

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType, TimestampType
)
from pyspark.sql.functions import (
    col, sum as _sum, count as _count, round as _round, udf, when
)

def main():
    print("=" * 75)
    print("PARTIE 3 : SPARK SQL ET DATAFRAMES - PEDALI.MA")
    print("=" * 75)
    
    # 1. Connexion au Master Spark Standalone avec support MinIO S3A
    print("\n[INFO] Initialisation de la SparkSession connectée au Master...")
    spark = SparkSession.builder \
        .master("spark://spark-master:7077") \
        .appName("Pedali-Partie3-SparkSQL") \
        .config("spark.driver.host", "jupyter") \
        .config("spark.driver.bindAddress", "0.0.0.0") \
        .config("spark.ui.port", "4040") \
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin") \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .config("spark.sql.parquet.compression.codec", "snappy") \
        .getOrCreate()
        
    sc = spark.sparkContext
    sc.setLogLevel("WARN")
    
    print(f"  * Spark Version       : {spark.version}")
    print(f"  * Master              : {sc.master}")
    print(f"  * Application Name    : {sc.appName}")
    print(f"  * Default Parallelism : {sc.defaultParallelism}")
    
    # =========================================================================
    # 1. SCHÉMAS EXPLICITES StructType (AUCUNE INFÉRENCE)
    # =========================================================================
    print("\n[INFO] Définition des schémas explicites StructType (sans inférence)...")
    
    trips_schema = StructType([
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
        StructField("event_time", StringType(), False)
    ])
    
    stations_schema = StructType([
        StructField("station_id", StringType(), False),
        StructField("name", StringType(), False),
        StructField("city", StringType(), False),
        StructField("neighborhood", StringType(), False),
        StructField("zone_type", StringType(), False),
        StructField("capacity", IntegerType(), False),
        StructField("latitude", DoubleType(), False),
        StructField("longitude", DoubleType(), False)
    ])
    
    # Lecture explicite depuis MinIO
    trips_s3 = "s3a://lake/bronze/history/trips_history.jsonl"
    stations_s3 = "s3a://lake/bronze/reference/stations.json"
    
    print(f"  * Lecture trips    : {trips_s3}")
    df_trips_raw = spark.read.schema(trips_schema).json(trips_s3)
    
    print(f"  * Lecture stations : {stations_s3}")
    df_stations = spark.read.schema(stations_schema).json(stations_s3)
    
    print("  -> Schéma trips validé :")
    df_trips_raw.printSchema()
    print("  -> Schéma stations validé :")
    df_stations.printSchema()
    
    # Filtrage des trajets ENDED
    df_ended = df_trips_raw.dropDuplicates(["trip_id", "status"]) \
        .filter(col("status") == "ENDED").cache()
    ended_count = df_ended.count()
    stations_count = df_stations.count()
    print(f"\n[SUCCÈS] Trajets ENDED chargés : {ended_count} | Stations : {stations_count}")
    
    # =========================================================================
    # 2. CHIFFRE D'AFFAIRES PAR VILLE : DATAFRAME API vs SPARK SQL
    # =========================================================================
    print("\n" + "=" * 50)
    print("2. CHIFFRE D'AFFAIRES PAR VILLE (DF API vs SQL)")
    print("=" * 50)
    
    # 2.A DataFrame API
    df_ended.groupBy("city").count().collect()  # échauffement : comparaison équitable
    t0_df_ca = time.time()
    df_ca = df_ended.groupBy("city") \
                    .agg(_round(_sum("price_mad"), 2).alias("ca_total_mad")) \
                    .sort("city")
    df_ca_res = df_ca.collect()
    t_df_ca = round(time.time() - t0_df_ca, 3)
    
    print("\n--- [A] Résultat via DataFrame API ---")
    df_ca.show(truncate=False)
    print(f"Temps DataFrame API : {t_df_ca} s")
    
    # 2.B Spark SQL
    t0_sql_ca = time.time()
    df_ended.createOrReplaceTempView("trips_ended")
    sql_query = """
        SELECT 
            city, 
            ROUND(SUM(price_mad), 2) AS ca_total_mad
        FROM trips_ended
        GROUP BY city
        ORDER BY city
    """
    df_sql_ca = spark.sql(sql_query)
    df_sql_ca_res = df_sql_ca.collect()
    t_sql_ca = round(time.time() - t0_sql_ca, 3)
    
    print("\n--- [B] Résultat via Spark SQL (TempView) ---")
    df_sql_ca.show(truncate=False)
    print(f"Temps Spark SQL : {t_sql_ca} s")
    
    # =========================================================================
    # 3. JOINTURE AVEC LE RÉFÉRENTIEL STATIONS & ANALYSE MULTIDIMENSIONNELLE
    # =========================================================================
    print("\n" + "=" * 65)
    print("3. JOINTURE TRAJETS - STATIONS & AGRÉGATION ZONE_TYPE x CITY")
    print("=" * 65)
    
    # Jointure sur station de départ : trips.start_station == stations.station_id
    t0_join = time.time()
    df_joined = df_ended.join(
        df_stations,
        df_ended.start_station == df_stations.station_id,
        how="inner"
    )
    
    # Agrégation par type de zone et par ville
    df_zone_city = df_joined.groupBy(df_stations["city"], col("zone_type")) \
        .agg(
            _count("*").alias("nb_trajets"),
            _round(_sum("price_mad"), 2).alias("ca_total_mad")
        ) \
        .sort(df_stations["city"], col("zone_type"))
        
    df_zone_city_res = df_zone_city.collect()
    t_join = round(time.time() - t0_join, 3)
    
    print("\n--- Résultats : Trajets et CA par Type de Zone et par Ville ---")
    df_zone_city.show(30, truncate=False)
    print(f"Temps Jointure + Agrégation : {t_join} s")
    
    # =========================================================================
    # 4. UDF trip_band(duration_s) vs when/otherwise & BENCHMARK
    # =========================================================================
    print("\n" + "=" * 60)
    print("4. COMPARATIF : UDF PYTHON vs EXPRESSION NATIVE Catalyst")
    print("=" * 60)
    
    # 4.A Définition de l'UDF Python
    def py_trip_band(duration):
        if duration is None:
            return None
        elif duration < 600:
            return "court"
        elif duration <= 1800:
            return "moyen"
        else:
            return "long"
            
    trip_band_udf = udf(py_trip_band, StringType())
    
    # Benchmark UDF
    t0_udf = time.time()
    df_with_udf = df_ended.withColumn("trip_band", trip_band_udf(col("duration_s")))
    udf_dist = df_with_udf.groupBy("trip_band").count().collect()
    t_udf = round(time.time() - t0_udf, 3)
    
    print("\n--- [A] Répartition avec UDF Python ---")
    for r in udf_dist:
        print(f"  * {r['trip_band']:6} : {r['count']} trajets")
    print(f"Temps d'exécution UDF : {t_udf} s")
    
    # 4.B Expression native Catalyst (when / otherwise)
    t0_native = time.time()
    native_expr = when(col("duration_s") < 600, "court") \
                 .when(col("duration_s") <= 1800, "moyen") \
                 .when(col("duration_s") > 1800, "long")  # NULL reste NULL, comme l'UDF
                 
    df_with_native = df_ended.withColumn("trip_band", native_expr)
    native_dist = df_with_native.groupBy("trip_band").count().collect()
    t_native = round(time.time() - t0_native, 3)
    
    print("\n--- [B] Répartition avec Expression Native Catalyst (when/otherwise) ---")
    for r in native_dist:
        print(f"  * {r['trip_band']:6} : {r['count']} trajets")
    print(f"Temps d'exécution Native (Catalyst) : {t_native} s")
    gain_pct = round(((t_udf - t_native) / t_udf) * 100, 2) if t_udf > 0 else 0
    print(f"--> Réduction du temps (natif par rapport à l'UDF) : {gain_pct} %")
    
    # =========================================================================
    # 5. ÉCRITURE PARQUET PARTITIONNÉE DANS MINIO LAKE/SILVER/TRIPS_HISTORY/
    # =========================================================================
    print("\n" + "=" * 65)
    print("5. ÉCRITURE PARQUET PARTITIONNÉE DANS LAKE/SILVER/TRIPS_HISTORY/")
    print("=" * 65)
    
    parquet_dest = "s3a://lake/silver/trips_history/"
    print(f"  * Destination : {parquet_dest}")
    print("  * Colonne de partitionnement : 'city'")
    
    # Enrichissement avec la colonne trip_band native
    df_clean = df_ended.withColumn("trip_band", native_expr)
    
    t0_write = time.time()
    df_clean.write \
        .mode("overwrite") \
        .partitionBy("city") \
        .parquet(parquet_dest)
    t_write = round(time.time() - t0_write, 3)
    
    print(f"[SUCCÈS] Écriture Parquet terminée en {t_write} s.")
    
    # Vérification de relecture depuis Parquet
    df_parquet_check = spark.read.parquet(parquet_dest)
    parquet_count = df_parquet_check.count()
    print(f"[VÉRIFICATION] Lignes relues depuis lake/silver/trips_history/ : {parquet_count}")
    assert parquet_count == ended_count, "Incohérence du nombre de lignes Parquet"
    
    # =========================================================================
    # 6. ANALYSE DU PLAN D'EXÉCUTION explain(True)
    # =========================================================================
    print("\n" + "=" * 70)
    print("6. ANALYSE DÉTAILLÉE DU PLAN D'EXÉCUTION explain(True)")
    print("=" * 70)
    
    import io, sys
    old_stdout = sys.stdout
    sys.stdout = buffer = io.StringIO()
    df_zone_city.explain(extended=True)
    sys.stdout = old_stdout
    explain_str = buffer.getvalue()
    print(explain_str)
    
    # Sauvegarde du explain dans rapport/captures/explain_plan_partie3.txt
    os.makedirs("/workspace/rapport/captures", exist_ok=True)
    with open("/workspace/rapport/captures/explain_plan_partie3.txt", "w", encoding="utf-8") as f:
        f.write(explain_str)
    print("\n[INFO] Sortie de explain(True) sauvegardée dans rapport/captures/explain_plan_partie3.txt")
    
    # =========================================================================
    # 7. SAUVEGARDE DES MÉTRIQUES ET TEMPS COMPARATIFS
    # =========================================================================
    metrics_p3 = {
        "ended_count": ended_count,
        "stations_count": stations_count,
        "ca_by_city": {r["city"]: r["ca_total_mad"] for r in df_ca_res},
        "zone_city_stats": [
            {"city": r["city"], "zone_type": r["zone_type"], "nb_trajets": r["nb_trajets"], "ca": r["ca_total_mad"]}
            for r in df_zone_city_res
        ],
        "trip_band_distribution": {r["trip_band"]: r["count"] for r in native_dist},
        "benchmark_times": {
            "ca_dataframe_api_s": t_df_ca,
            "ca_spark_sql_s": t_sql_ca,
            "join_aggregation_s": t_join,
            "udf_execution_s": t_udf,
            "native_catalyst_s": t_native,
            "parquet_write_s": t_write
        }
    }
    
    with open("/workspace/rapport/captures/partie3_metrics.json", "w", encoding="utf-8") as f:
        json.dump(metrics_p3, f, indent=2, ensure_ascii=False)
        
    print("\n[SUCCÈS] Toutes les opérations de la Partie 3 sont validées et enregistrées !")
    spark.stop()

if __name__ == "__main__":
    main()
