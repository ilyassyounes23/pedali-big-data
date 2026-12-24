#!/usr/bin/env python3
"""
Traitement Batch avec SparkCore (RDD) - Projet Pedali.ma
Écosystème Big Data 2 - 5ème année EMSI

Ce script implémente l'intégralité de la Partie 2 du cahier des charges :
1. Chargement de l'historique depuis MinIO S3A via sc.textFile() et parsing json.loads()
2. Filtrage des trajets terminés (status == 'ENDED')
3. Calcul du chiffre d'affaires par ville (map + reduceByKey)
4. Calcul de la durée moyenne par ville et véhicule en une seule passe d'agrégation
5. Top 5 des stations de départ les plus fréquentées (takeOrdered)
6. Extraction et analyse du Lineage RDD via toDebugString()
7. Mesure précise des temps d'exécution
"""

import os
import time
import json
import findspark
findspark.init("/opt/spark")

from pyspark.sql import SparkSession

def main():
    print("=" * 70)
    print("PARTIE 2 : TRAITEMENT BATCH AVEC SPARKCORE (RDD) - PEDALI.MA")
    print("=" * 70)
    
    # 1. Connexion au Master Spark Standalone avec support MinIO S3A
    print("\n[INFO] Initialisation de la SparkSession sur le cluster Standalone...")
    spark = SparkSession.builder \
        .master("spark://spark-master:7077") \
        .appName("Pedali-Partie2-Batch-RDD") \
        .config("spark.driver.host", "jupyter") \
        .config("spark.driver.bindAddress", "0.0.0.0") \
        .config("spark.ui.port", "4040") \
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin") \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .getOrCreate()
        
    sc = spark.sparkContext
    sc.setLogLevel("WARN")
    
    print(f"  * Spark Version       : {spark.version}")
    print(f"  * Master              : {sc.master}")
    print(f"  * Application Name    : {sc.appName}")
    print(f"  * Default Parallelism : {sc.defaultParallelism}")
    
    # =========================================================================
    # ÉTAPE 2.1 & 2.2 : Chargement en RDD depuis MinIO et Parsing JSON
    # =========================================================================
    s3_path = "s3a://lake/bronze/history/trips_history.jsonl"
    print(f"\n[INFO] Chargement du fichier brut depuis : {s3_path}")
    
    t0_load = time.time()
    # Transformation 1 : Lecture du fichier texte
    rdd_raw = sc.textFile(s3_path)
    # Transformation 2 : Parsing de chaque ligne JSON
    rdd_trips = rdd_raw.map(lambda line: json.loads(line)) \
        .map(lambda t: ((t["trip_id"], t["status"]), t)) \
        .reduceByKey(lambda a, b: a) \
        .values()  # suppression des ~2 % de doublons (trip_id, status)
    
    # Action pour valider le chargement
    total_events = rdd_trips.count()
    t_load = round(time.time() - t0_load, 3)
    print(f"[SUCCÈS] Événements uniques chargés : {total_events} (temps: {t_load} s)")
    
    # =========================================================================
    # ÉTAPE 2.3 : Filtrage des trajets terminés (status == 'ENDED')
    # =========================================================================
    print("\n[INFO] Filtrage des trajets avec status == 'ENDED'...")
    t0_filter = time.time()
    # Transformation 3 : Filtrage
    rdd_ended = rdd_trips.filter(lambda trip: trip.get("status") == "ENDED")
    rdd_ended.cache() # Mise en cache pour les transformations suivantes
    
    ended_count = rdd_ended.count()
    t_filter = round(time.time() - t0_filter, 3)
    print(f"[SUCCÈS] Trajets terminés (ENDED) : {ended_count} (temps: {t_filter} s)")
    
    # =========================================================================
    # ÉTAPE 2.4 : Calcul du chiffre d'affaires total par ville (map + reduceByKey)
    # =========================================================================
    print("\n[INFO] Calcul du Chiffre d'Affaires total par ville...")
    t0_ca = time.time()
    # Transformation 4 : map vers (ville, prix)
    # Transformation 5 : reduceByKey pour sommer les montants
    rdd_ca = rdd_ended.map(lambda t: (t["city"], t["price_mad"])) \
                      .reduceByKey(lambda a, b: a + b) \
                      .mapValues(lambda total: round(total, 2))  # arrondi final seulement
                      
    # Action : collect()
    ca_results = rdd_ca.collect()
    t_ca = round(time.time() - t0_ca, 3)
    
    print("\n" + "=" * 45)
    print(" CHIFFRE D'AFFAIRES PAR VILLE (SPARK RDD)")
    print("=" * 45)
    ca_dict = dict(ca_results)
    total_ca = 0.0
    for city in sorted(ca_dict.keys()):
        ca = ca_dict[city]
        total_ca += ca
        print(f"  * {city:15} : {ca:12.2f} MAD")
    print("-" * 45)
    print(f"  TOTAL NATIONAL   : {total_ca:12.2f} MAD")
    print(f"  Temps d'exécution: {t_ca} secondes")
    print("=" * 45)
    
    # =========================================================================
    # ÉTAPE 2.5 : Durée moyenne par ville et type de véhicule (en 1 seule passe)
    # =========================================================================
    print("\n[INFO] Calcul des durées moyennes par ville et par type de véhicule...")
    t0_dur = time.time()
    # Transformation 6 : map vers ((ville, type), (duree, 1))
    # Transformation 7 : reduceByKey pour sommer les durées et compter les trajets
    # Transformation 8 : mapValues pour calculer moyenne = somme / compte
    rdd_duration = rdd_ended \
        .map(lambda t: ((t["city"], t["vehicle_type"]), (t["duration_s"], 1))) \
        .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1])) \
        .mapValues(lambda stat: (round(stat[0] / stat[1], 2), round(stat[0] / stat[1] / 60.0, 2), stat[1]))
        
    duration_results = rdd_duration.collect()
    t_dur = round(time.time() - t0_dur, 3)
    
    print("\n" + "=" * 65)
    print(" DURÉE MOYENNE PAR VILLE ET PAR VÉHICULE (SPARK RDD)")
    print("=" * 65)
    print(f" {'Ville':12} | {'Véhicule':8} | {'Moyenne (s)':12} | {'Moyenne (min)':13} | {'Trajets':8}")
    print("-" * 65)
    for (city, v_type), (avg_s, avg_min, count) in sorted(duration_results):
        print(f" {city:12} | {v_type:8} | {avg_s:12.2f} | {avg_min:13.2f} | {count:8}")
    print("-" * 65)
    print(f" Temps d'exécution: {t_dur} secondes")
    print("=" * 65)
    
    # =========================================================================
    # ÉTAPE 2.6 : Top 5 des stations de départ les plus fréquentées
    # =========================================================================
    print("\n[INFO] Calcul du Top 5 des stations de départ...")
    t0_top5 = time.time()
    # Transformation 9 : map vers (station_depart, 1)
    # Transformation 10 : reduceByKey pour compter par station
    # Action : takeOrdered(5, key=lambda x: (-x[1], x[0]))
    rdd_stations = rdd_ended.map(lambda t: (t["start_station"], 1)).reduceByKey(lambda a, b: a + b)
    top5_stations = rdd_stations.takeOrdered(5, key=lambda x: (-x[1], x[0]))
    t_top5 = round(time.time() - t0_top5, 3)
    
    print("\n" + "=" * 50)
    print(" TOP 5 STATIONS DE DÉPART (SPARK RDD)")
    print("=" * 50)
    print(f" {'Rang':5} | {'Identifiant Station':20} | {'Nombre de Départs':18}")
    print("-" * 50)
    for rank, (station_id, nb) in enumerate(top5_stations, 1):
        print(f"  {rank:3}  | {station_id:20} | {nb:18}")
    print("-" * 50)
    print(f" Temps d'exécution: {t_top5} secondes")
    print("=" * 50)
    
    # =========================================================================
    # ÉTAPE 2.7 : Lineage RDD avec toDebugString()
    # =========================================================================
    print("\n" + "=" * 70)
    print(" LINEAGE RDD (toDebugString) DES TRAITEMENTS")
    print("=" * 70)
    
    lineage_ca = rdd_ca.toDebugString().decode("utf-8")
    lineage_dur = rdd_duration.toDebugString().decode("utf-8")
    lineage_top5 = rdd_stations.toDebugString().decode("utf-8")
    
    print("\n--- Lineage : Chiffre d'affaires par ville (rdd_ca) ---")
    print(lineage_ca)
    
    print("\n--- Lineage : Durées moyennes par ville/véhicule (rdd_duration) ---")
    print(lineage_dur)
    
    print("\n--- Lineage : Stations de départ (rdd_stations) ---")
    print(lineage_top5)
    
    print("\nTransformations (lazy) : textFile, map, filter, reduceByKey, mapValues, values")
    print("Actions : count, collect, takeOrdered")

    # Sauvegarde des résultats et métriques pour le rapport
    benchmark_data = {
        "total_events": total_events,
        "ended_events": ended_count,
        "ca_by_city": ca_dict,
        "total_ca": round(total_ca, 2),
        "top5_stations": top5_stations,
        "durations": [
            {"city": k[0], "vehicle_type": k[1], "avg_s": v[0], "avg_min": v[1], "count": v[2]}
            for k, v in sorted(duration_results)
        ],
        "execution_times": {
            "load_count_s": t_load,
            "filter_count_s": t_filter,
            "ca_computation_s": t_ca,
            "duration_computation_s": t_dur,
            "top5_computation_s": t_top5
        },
        "lineage": {
            "ca": lineage_ca,
            "duration": lineage_dur,
            "top5": lineage_top5
        }
    }
    
    os.makedirs("/workspace/rapport/captures", exist_ok=True)
    with open("/workspace/rapport/captures/partie2_metrics.json", "w", encoding="utf-8") as f:
        json.dump(benchmark_data, f, indent=2, ensure_ascii=False)
        
    print("\n[INFO] Métriques et lineage sauvegardés dans rapport/captures/partie2_metrics.json")
    
    # Pause courte pour permettre la capture de Spark UI
    print("[INFO] Maintien actif de l'application pendant 20s pour capture Spark UI...")
    time.sleep(20)
    
    spark.stop()
    print("[INFO] Traitement Batch SparkCore terminé avec succès !")

if __name__ == "__main__":
    main()
