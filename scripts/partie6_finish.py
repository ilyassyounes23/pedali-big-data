#!/usr/bin/env python3
"""
Partie 6 - reprise après correction des motifs GraphFrames.

Le premier run a produit toutes les tables (prep, graphx_in, centralite,
corridors, soldes, rebalancing) mais les DataFrames de motifs contenaient
des structs de sommets au lieu d'ids, ce qui a fait échouer la vérification
des scénarios à la toute fin.

Ce script :
1. Recharge prep/vertices + prep/edges (beaucoup plus rapide que Silver)
2. Recalcule les motifs allers-retours et boucles de 3 avec les bons ids
3. Refait la vérification des scénarios + la table des flux pendulaires

Usage (dans le conteneur jupyter) :
    python3 scripts/partie6_finish.py
"""

import sys
sys.path.insert(0, "/workspace/scripts")

from pyspark.sql import functions as F
from pyspark.sql.functions import col, lit

from partie6_graphframes import (
    OUT, spark_session, motif_allers_retours, motif_boucles3,
    verify_scenarios, pendular_table,
    MIN_TRIPS_MOTIF_AR, MIN_TRIPS_MOTIF_3,
)


def main():
    spark = spark_session()
    spark.sparkContext.setLogLevel("ERROR")

    stations = spark.read.parquet(f"{OUT}/prep/vertices").persist()
    edges = spark.read.parquet(f"{OUT}/prep/edges").persist()
    edges_period = spark.read.parquet(f"{OUT}/prep/edges_period").persist()
    soldes = spark.read.parquet(f"{OUT}/soldes_periode")

    cities = sorted([r["city"] for r in stations.select("city").distinct().collect()])
    motif3_by_city = {}
    for city in cities:
        from graphframes import GraphFrame
        vc = stations.filter(col("city") == city)
        ec = edges.filter(col("city") == city)
        print(f"\n===== {city} =====")

        g_ar = GraphFrame(vc.select("id"),
                          ec.filter(col("n_trips") >= MIN_TRIPS_MOTIF_AR)
                            .select("src", "dst", "n_trips"))
        ar = motif_allers_retours(g_ar, city)
        ar.write.mode("overwrite").parquet(f"{OUT}/motifs_aller_retour/ville={city}")
        print(f"  [MOTIF] allers-retours : {ar.count()}")

        g3 = GraphFrame(vc.select("id"),
                        ec.filter(col("n_trips") >= MIN_TRIPS_MOTIF_3)
                          .select("src", "dst", "n_trips"))
        c3 = motif_boucles3(g3, city)
        c3.write.mode("overwrite").parquet(f"{OUT}/motifs_boucle3/ville={city}")
        print(f"  [MOTIF] boucles de 3   : {c3.count()}")
        motif3_by_city[city] = c3

    verify_scenarios(spark, soldes, motif3_by_city, edges_period, stations)
    pendular_table(spark, stations, edges_period)

    print("\n[TERMINE] Partie 6 GraphFrames terminée")
    spark.stop()


if __name__ == "__main__":
    main()
