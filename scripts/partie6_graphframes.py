#!/usr/bin/env python3
"""
Partie 6 - Analyse de graphes avec GraphFrames (PySpark)
Projet Écosystème Big Data 2 - Pedali.ma

À partir de la couche Silver (Parquet, lake/silver/trips_clean/) :
1. Prépare les sommets (stations.json) et les arêtes TRIP agrégées
   (start_station -> end_station) avec n_trips, durée et distance moyennes,
   plus une déclinaison par période (matin / journee / soir).
2. Exporte le graphe et les entrées GraphX (VertexId Long) en Parquet
   sous s3a://lake/gold/graph_analysis/.
3. GraphFrames : GraphFrame par ville, comptages, motifs (allers-retours,
   boucles de 3 stations, corridors), degrés pondérés, PageRank,
   soldes nets par période -> stations sources / puits.
4. Recommandations de rééquilibrage (seuils explicites) + vérification
   des scénarios injectés par producer.py.

Usage (dans le conteneur jupyter) :
    python3 scripts/partie6_graphframes.py
"""

import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import col, lit, when, hour, avg, count, sum as spark_sum, abs as spark_abs
from pyspark.sql.window import Window
from pyspark.sql.types import LongType, StructType, StructField, StringType, IntegerType

OUT = "s3a://lake/gold/graph_analysis"
SILVER = "s3a://lake/silver/trips_clean/"
STATIONS_JSON = "s3a://lake/bronze/reference/stations.json"

# Périodes de la journée (heure UTC de event_time)
#   matin   : 5h-11h   (trajets vers les affaires)
#   journee : 11h-17h
#   soir    : 17h-5h   (retours domicile, sorties)
def period_expr():
    h = hour(col("event_time"))
    return when((h >= 5) & (h < 11), "matin") \
        .when((h >= 11) & (h < 17), "journee") \
        .otherwise("soir")

# Seuils explicites de rééquilibrage (documentés dans le rapport)
MIN_TRIPS_CORRIDOR = 10      # corridor "très fréquenté" : >= 10 trajets
MIN_TRIPS_MOTIF_AR = 3       # arêtes retenues pour le motif aller-retour
MIN_TRIPS_MOTIF_3 = 5        # arêtes retenues pour les boucles de 3 stations
SEUIL_SOLDE_CAPACITY = 0.30  # |arrivées - départs| / capacité > 30 %


def spark_session():
    return (SparkSession.builder
        .master("spark://spark-master:7077")
        .appName("Pedali-Partie6-GraphFrames")
        .config("spark.driver.host", "jupyter")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate())


def build_graph_tables(spark):
    """Sommets + arêtes depuis Silver, avec gestion orphelins et boucles."""
    stations = spark.read.json(STATIONS_JSON) \
        .select("station_id", "name", "city", "neighborhood",
                "zone_type", "capacity", "latitude", "longitude") \
        .dropDuplicates(["station_id"]) \
        .withColumnRenamed("station_id", "id") \
        .persist()

    ended = spark.read.parquet(SILVER) \
        .filter(col("status") == "ENDED") \
        .filter(col("end_station").isNotNull()) \
        .persist()

    # Arêtes agrégées par couple de stations et par ville
    edges = ended.groupBy("city", "start_station", "end_station") \
        .agg(
            count("*").alias("n_trips"),
            avg("duration_s").alias("avg_duration_s"),
            avg("distance_km").alias("avg_distance_km"),
            spark_sum("price_mad").alias("ca_mad"),
        ).withColumnRenamed("start_station", "src") \
         .withColumnRenamed("end_station", "dst") \
        .persist()

    # Arêtes par période (pour les soldes nets)
    edges_period = ended.withColumn("period", period_expr()) \
        .groupBy("city", "start_station", "end_station", "period") \
        .agg(count("*").alias("n_trips")) \
        .withColumnRenamed("start_station", "src") \
        .withColumnRenamed("end_station", "dst") \
        .persist()

    # Boucles (départ = arrivée) : traitées à part, exclues du graphe principal
    loops = edges.filter(col("src") == col("dst"))
    edges_main = edges.filter(col("src") != col("dst"))
    edges_period_main = edges_period.filter(col("src") != col("dst"))

    # Arêtes orphelines : extrémité absente du référentiel stations
    station_ids = stations.select("id")
    orphan_src = edges_main.select("src").distinct() \
        .join(station_ids, col("src") == col("id"), "left_anti")
    orphan_dst = edges_main.select("dst").distinct() \
        .join(station_ids, col("dst") == col("id"), "left_anti")
    orphan_ids = orphan_src.union(orphan_dst).distinct()
    n_orphan_stations = orphan_ids.count()

    edges_clean = edges_main.join(
        station_ids.select(col("id").alias("src")), "src", "left_semi"
    ).join(
        station_ids.select(col("id").alias("dst")), "dst", "left_semi"
    ).persist()
    edges_period_clean = edges_period_main.join(
        station_ids.select(col("id").alias("src")), "src", "left_semi"
    ).join(
        station_ids.select(col("id").alias("dst")), "dst", "left_semi"
    ).persist()

    print(f"[INFO] Sommets           : {stations.count()}")
    print(f"[INFO] Arêtes brutes    : {edges.count()} "
          f"(boucles isolées : {loops.count()})")
    print(f"[INFO] Arêtes orphelines: {edges_main.count() - edges_clean.count()} "
          f"({n_orphan_stations} stations inconnues)")
    print(f"[INFO] Arêtes retenues  : {edges_clean.count()}")

    return stations, edges_clean, edges_period_clean, loops


def export_graphx_inputs(spark, stations, edges):
    """Entrées pour le traitement GraphX Scala : VertexId Long unique."""
    v_gx = stations.withColumn(
        "vid", F.row_number().over(Window.orderBy("id")).cast(LongType()) - 1
    )
    id2vid = v_gx.select("id", "vid")
    e_gx = edges.join(
        id2vid.withColumnRenamed("id", "src").withColumnRenamed("vid", "src_vid"), "src"
    ).join(
        id2vid.withColumnRenamed("id", "dst").withColumnRenamed("vid", "dst_vid"), "dst"
    ).select("city", "src_vid", "dst_vid", "n_trips",
             "avg_duration_s", "avg_distance_km", "ca_mad")

    v_gx.select("vid", "id", "name", "city", "neighborhood",
                "zone_type", "capacity", "latitude", "longitude") \
        .write.mode("overwrite").parquet(f"{OUT}/graphx_in/vertices")
    e_gx.write.mode("overwrite").parquet(f"{OUT}/graphx_in/edges")
    print("[INFO] Entrées GraphX exportées (vid Long) -> graphx_in/")


def motif_allers_retours(g, city):
    """(a)-[e1]->(b); (b)-[e2]->(a) : couples de stations avec flux dans les 2 sens."""
    motif = g.find("(a)-[e1]->(b); (b)-[e2]->(a)") \
        .select(col("a.id").alias("a"), col("b.id").alias("b")) \
        .filter("a != b")
    # Une même paire est trouvée 2 fois (a,b) et (b,a) -> canonisation
    canon = motif.withColumn("lo", F.least("a", "b")) \
        .withColumn("hi", F.greatest("a", "b")) \
        .select("lo", "hi").dropDuplicates(["lo", "hi"])
    return canon.withColumn("city", lit(city)) \
        .withColumnRenamed("lo", "station_a").withColumnRenamed("hi", "station_b")


def motif_boucles3(g, city):
    """(a)->(b); (b)->(c); (c)->(a) : cycles orientés de longueur 3."""
    motif = g.find("(a)-[]->(b); (b)-[]->(c); (c)-[]->(a)") \
        .select(col("a.id").alias("a"), col("b.id").alias("b"),
                col("c.id").alias("c")) \
        .filter("a < b AND a < c AND b != c")
    # a = plus petit id : chaque cycle apparaît une fois, les deux sens restent distincts
    return motif.withColumn("city", lit(city))


def analyze_city(spark, city, stations, edges, edges_period):
    """Analyses GraphFrames pour une ville : degrés, PageRank, motifs, corridors."""
    from graphframes import GraphFrame

    vc = stations.filter(col("city") == city)
    ec = edges.filter(col("city") == city)

    print(f"\n===== {city} : {vc.count()} sommets, {ec.count()} arêtes =====")

    # --- GraphFrames complet : degrés + PageRank ---
    g = GraphFrame(vc.select("id", "name", "zone_type", "capacity"),
                   ec.select("src", "dst", "n_trips", "avg_duration_s",
                             "avg_distance_km"))

    pr = g.pageRank(resetProbability=0.15, maxIter=10) \
        .vertices.select("id", "pagerank")

    # Degrés GraphFrames (non pondérés) + pondérés (somme des n_trips)
    degs = g.inDegrees.join(g.outDegrees, on="id", how="outer") \
        .fillna(0, ["inDegree", "outDegree"])
    w_out = ec.groupBy("src").agg(spark_sum("n_trips").alias("w_out"))
    w_in = ec.groupBy("dst").agg(spark_sum("n_trips").alias("w_in"))
    centralite = vc.select("id", "name", "zone_type", "capacity") \
        .join(degs, "id", "left").fillna(0, ["inDegree", "outDegree"]) \
        .join(w_out.withColumnRenamed("src", "id"), "id", "left") \
        .join(w_in.withColumnRenamed("dst", "id"), "id", "left") \
        .fillna(0, ["w_out", "w_in"]) \
        .withColumn("solde_trafic", col("w_in") - col("w_out")) \
        .join(pr, "id", "left") \
        .withColumn("city", lit(city))
    centralite.write.mode("overwrite").parquet(f"{OUT}/centralite/ville={city}")

    # --- Motifs sur sous-graphe seuillé (contrôle du coût) ---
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

    # --- Corridors très fréquentés ---
    corr = ec.filter(col("n_trips") >= MIN_TRIPS_CORRIDOR) \
        .withColumn("city", lit(city)) \
        .orderBy(col("n_trips").desc())
    corr.write.mode("overwrite").parquet(f"{OUT}/corridors/ville={city}")
    print(f"  [CORRIDOR] >= {MIN_TRIPS_CORRIDOR} trajets : {corr.count()}")

    return c3


def build_soldes(spark, stations, edges_period, n_days=1):
    """Solde net par station et par période : arrivées - départs."""
    frames = []
    base = stations.select("id", "name", "city", "zone_type", "capacity")
    for p in ["matin", "journee", "soir"]:
        out_p = edges_period.filter(col("period") == p) \
            .groupBy("src").agg(spark_sum("n_trips").alias("departures"))
        in_p = edges_period.filter(col("period") == p) \
            .groupBy("dst").agg(spark_sum("n_trips").alias("arrivees"))
        df = base.join(out_p.withColumnRenamed("src", "id"), "id", "left") \
            .join(in_p.withColumnRenamed("dst", "id"), "id", "left") \
            .fillna(0, ["departures", "arrivees"]) \
            .withColumn("period", lit(p)) \
            .withColumn("solde_net", col("arrivees") - col("departures")) \
            .withColumn("solde_ratio", col("solde_net") / lit(n_days) / col("capacity"))  # moyenne par jour
        frames.append(df.select("id", "name", "city", "zone_type", "capacity",
                                "period", "departures", "arrivees",
                                "solde_net", "solde_ratio"))
    soldes = frames[0]
    for f in frames[1:]:
        soldes = soldes.union(f)
    return soldes


def rebalancing(spark, soldes, n_days=1):
    """Recommandations de rééquilibrage : seuils explicites + tournées camions."""
    seuil = SEUIL_SOLDE_CAPACITY
    alerte = soldes.filter(spark_abs(col("solde_ratio")) >= seuil)

    # solde_ratio < 0 -> station qui se vide (à réapprovisionner)
    # solde_ratio > 0 -> station qui se remplit (à délester)
    actions = alerte.withColumn(
        "action", when(col("solde_ratio") < 0, lit("REAPPROVISIONNER"))
                  .otherwise(lit("DELESTER"))
    )

    # Tournées camions : par ville + période, apparie les plus grosses
    # sources (solde le plus négatif) avec les plus gros puits
    routes = []
    cities = [r["city"] for r in soldes.select("city").distinct().collect()]
    for city in cities:
        for p in ["matin", "journee", "soir"]:
            srcs = actions.filter(
                (col("city") == city) & (col("period") == p) &
                (col("solde_ratio") < 0)
            ).orderBy("solde_ratio").limit(5) \
             .select(col("id").alias("src_id"), "name", "solde_net",
                     "capacity", "solde_ratio")
            dsts = actions.filter(
                (col("city") == city) & (col("period") == p) &
                (col("solde_ratio") > 0)
            ).orderBy(col("solde_ratio").desc()).limit(5) \
             .select(col("id").alias("dst_id"),
                     col("name").alias("dst_name"),
                     col("solde_net").alias("dst_solde"),
                     col("capacity").alias("dst_capacity"),
                     col("solde_ratio").alias("dst_solde_ratio"))
            srows = [r.asDict() for r in srcs.collect()]
            drows = [r.asDict() for r in dsts.collect()]
            for i, s in enumerate(srows):
                if i < len(drows):
                    d = drows[i]
                    # Un camion ne déplace pas plus que la capacité des stations
                    qte = min(abs(s["solde_net"]) // n_days, d["dst_solde"] // n_days,
                              s["capacity"], d["dst_capacity"])
                    if qte < 1:
                        continue
                    # On charge à la station qui sature, on livre à celle qui se vide
                    routes.append({
                        "city": city, "period": p,
                        "camion": f"CAM-{city[:3].upper()}-{p[:3].upper()}-{i+1}",
                        "chargement_id": d["dst_id"], "chargement_name": d["dst_name"],
                        "livraison_id": s["src_id"], "livraison_name": s["name"],
                        "quantite_velos": int(qte),
                        "motif": f"surplus {d['dst_solde_ratio']:.2f} -> "
                                 f"deficit {s['solde_ratio']:.2f}",
                    })
    cols = ["city", "period", "camion", "chargement_id", "chargement_name",
            "livraison_id", "livraison_name", "quantite_velos", "motif"]
    schema = StructType([
        StructField(c, IntegerType() if c == "quantite_velos" else StringType())
        for c in cols])
    rt = spark.createDataFrame(routes, schema)

    w_actions = actions.write.mode("overwrite")
    (w_actions.partitionBy("city") if actions.take(1) else w_actions) \
        .parquet(f"{OUT}/rebalancing/actions")
    w_rt = rt.write.mode("overwrite")
    (w_rt.partitionBy("city") if routes else w_rt) \
        .parquet(f"{OUT}/rebalancing/tournees_camions")
    print(f"[INFO] Stations en alerte (|solde|/capacité >= {seuil}) : {alerte.count()}")
    print(f"[INFO] Tournées camions proposées        : {len(routes)}")
    rt.show(30, truncate=False)


def verify_scenarios(spark, soldes, motif3_by_city, edges_period, stations):
    """Vérifie que les scénarios injectés par producer.py sont retrouvés."""
    print("\n===== VÉRIFICATION DES SCÉNARIOS INJECTÉS =====")

    # Scénario 2 : station qui se vide (première station de Casablanca)
    casa0 = stations.filter(col("city") == "Casablanca") \
        .orderBy("id").limit(1).select("id").collect()[0]["id"]
    print(f"--- Station qui se vide ({casa0}, Casablanca) ---")
    soldes.filter((col("city") == "Casablanca") & (col("id") == casa0)) \
        .orderBy("period").show()

    # Scénario 1 : boucle touristique Marrakech (3 premières stations tourisme)
    marr_st = stations.filter(
        (col("city") == "Marrakech") & (col("zone_type") == "tourisme")
    ).orderBy("id").limit(3).select("id").collect()
    loop_ids = sorted([r["id"] for r in marr_st])
    print(f"--- Boucle touristique attendue : {loop_ids} ---")
    if len(loop_ids) == 3:
        c3 = motif3_by_city.get("Marrakech")
        if c3 is not None:
            expected = F.array(*[lit(x) for x in loop_ids])
            hit = c3.filter(F.expr("array_sort(array(a,b,c))") == expected)
            print(f"  Cycle trouvé dans les motifs : {hit.count()} occurrence(s)")
            hit.show(truncate=False)
        ep = edges_period.filter(col("city") == "Marrakech") \
            .filter(col("src").isin(loop_ids) & col("dst").isin(loop_ids)) \
            .groupBy("src", "dst", "period").agg(spark_sum("n_trips").alias("n")) \
            .orderBy("period", "src", "dst")
        print("  Trajets entre les 3 stations touristiques :")
        ep.show(40, truncate=False)

    # Scénario 3 : flux pendulaires (résidentiel <-> centre d'affaires)
    print("--- Flux pendulaires par période (zone_type src -> dst) ---")
    pend = edges_period.join(
        stations.select(col("id").alias("src"), col("zone_type").alias("zt_src")), "src"
    ).join(
        stations.select(col("id").alias("dst"), col("zone_type").alias("zt_dst")), "dst"
    ).filter(
        ((col("zt_src") == "residentiel") & (col("zt_dst") == "centre d'affaires")) |
        ((col("zt_src") == "centre d'affaires") & (col("zt_dst") == "residentiel"))
    ).groupBy("city", "period", "zt_src", "zt_dst") \
     .agg(spark_sum("n_trips").alias("n_trips")) \
     .orderBy("city", "period", "zt_src", "zt_dst")
    pend.show(60, truncate=False)


def pendular_table(spark, stations, edges_period):
    "Exporte la table des flux pendulaires (pour le rapport)."
    pend = edges_period.join(
        stations.select(col("id").alias("src"), col("zone_type").alias("zt_src")), "src"
    ).join(
        stations.select(col("id").alias("dst"), col("zone_type").alias("zt_dst")), "dst"
    ).filter(
        ((col("zt_src") == "residentiel") & (col("zt_dst") == "centre d'affaires")) |
        ((col("zt_src") == "centre d'affaires") & (col("zt_dst") == "residentiel"))
    ).groupBy("city", "period", "zt_src", "zt_dst") \
     .agg(spark_sum("n_trips").alias("n_trips"))
    pend.write.mode("overwrite").parquet(f"{OUT}/scenarios/flux_pendulaires")


def main():
    spark = spark_session()
    spark.sparkContext.setLogLevel("ERROR")

    stations, edges, edges_period, loops = build_graph_tables(spark)
    export_graphx_inputs(spark, stations, edges)

    # Persiste les tables de base pour GraphX et les comparaisons
    stations.write.mode("overwrite").parquet(f"{OUT}/prep/vertices")
    edges.write.mode("overwrite").parquet(f"{OUT}/prep/edges")
    edges_period.write.mode("overwrite").parquet(f"{OUT}/prep/edges_period")
    loops.write.mode("overwrite").parquet(f"{OUT}/prep/loops")

    cities = sorted([r["city"] for r in stations.select("city").distinct().collect()])
    motif3_by_city = {}
    t0 = time.time()
    for city in cities:
        motif3_by_city[city] = analyze_city(spark, city, stations, edges, edges_period)
    print(f"[TEMPS] Analyses GraphFrames : {time.time() - t0:.1f} s")

    n_days = max(1, spark.read.parquet(SILVER).select("date").distinct().count())
    soldes = build_soldes(spark, stations, edges_period, n_days)
    soldes.write.mode("overwrite").partitionBy("city").parquet(f"{OUT}/soldes_periode")
    print(f"[INFO] Soldes par période exportés : {soldes.count()} lignes")

    rebalancing(spark, soldes, n_days)
    verify_scenarios(spark, soldes, motif3_by_city, edges_period, stations)
    pendular_table(spark, stations, edges_period)

    print("\n[TERMINE] Exports sous", OUT)
    spark.stop()


if __name__ == "__main__":
    main()
