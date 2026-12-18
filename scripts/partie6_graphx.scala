// Partie 6 - Analyse de graphes avec GraphX (Scala)
// Projet Écosystème Big Data 2 - Pedali.ma
//
// Lit les tables préparées par partie6_graphframes.py :
//   s3a://lake/gold/graph_analysis/graphx_in/vertices  (vid Long, attributs station)
//   s3a://lake/gold/graph_analysis/graphx_in/edges     (src_vid, dst_vid, n_trips)
// Calcule : degrees, pageRank, connectedComponents, shortestPaths
// vers la gare principale de chaque ville, degrés pondérés.
// Résultats -> s3a://lake/gold/graph_analysis/graphx_out/ (partitionné par ville)
//
// Lancement (depuis le conteneur jupyter) :
//   /opt/spark/bin/spark-shell --master spark://spark-master:7077 \
//       --conf spark.driver.host=jupyter \
//       -i /workspace/scripts/partie6_graphx.scala

import org.apache.spark.sql.functions._
import org.apache.spark.graphx._
import org.apache.spark.graphx.lib.ShortestPaths
import org.apache.spark.graphx.lib.PageRank

// --- Config S3A / MinIO (Hadoop conf partagée par tous les executors) ---
sc.hadoopConfiguration.set("fs.s3a.endpoint", "http://minio:9000")
sc.hadoopConfiguration.set("fs.s3a.access.key", "minioadmin")
sc.hadoopConfiguration.set("fs.s3a.secret.key", "minioadmin")
sc.hadoopConfiguration.set("fs.s3a.path.style.access", "true")
sc.hadoopConfiguration.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")

val BASE = "s3a://lake/gold/graph_analysis"

// --- Chargement des tables ---
val vdf = spark.read.parquet(s"$BASE/graphx_in/vertices")
val edf = spark.read.parquet(s"$BASE/graphx_in/edges")

println(s"[GRAPHX] Sommets : ${vdf.count()} | Arêtes : ${edf.count()}")

// Attributs sommet : (id, name, city, zone_type, capacity)
val vertices = vdf.rdd.map { r =>
  r.getLong(0) -> (r.getString(1), r.getString(2), r.getString(3),
                   r.getString(5), r.getLong(6))
}

// Arêtes : Edge(src_vid, dst_vid, n_trips)
val edges = edf.rdd.map { r =>
  Edge(r.getLong(1), r.getLong(2), r.getLong(3))
}

val g = Graph(vertices, edges)

// --- Degrés pondérés (somme des n_trips) ---
val wOut = edf.groupBy("src_vid").agg(sum("n_trips").as("w_out"))
val wIn = edf.groupBy("dst_vid").agg(sum("n_trips").as("w_in"))

// Assemblage de la table de métriques via DataFrames (plus lisible)
val vflat = g.vertices.map { case (vid, (sid, sname, city, zt, cap)) =>
  (vid, sid, sname, city, zt, cap)
}.toDF("vid", "id", "name", "city", "zone_type", "capacity")

val degDf = g.degrees.toDF("vid", "degree")
val inDf = g.inDegrees.toDF("vid", "in_degree")
val outDf = g.outDegrees.toDF("vid", "out_degree")
val prDf = PageRank.run(g, 10, 0.15)
  .vertices.toDF("vid", "pagerank")
val ccDf = g.connectedComponents().vertices.toDF("vid", "component")

val woutDf = wOut.withColumnRenamed("src_vid", "vid")
val winDf = wIn.withColumnRenamed("dst_vid", "vid")

val metricsFull = vflat
  .join(degDf, Seq("vid"), "left")
  .join(inDf, Seq("vid"), "left")
  .join(outDf, Seq("vid"), "left")
  .join(prDf, Seq("vid"), "left")
  .join(ccDf, Seq("vid"), "left")
  .join(woutDf, Seq("vid"), "left")
  .join(winDf, Seq("vid"), "left")
  .na.fill(0, Seq("degree", "in_degree", "out_degree", "w_out", "w_in"))
  .withColumn("pagerank", coalesce($"pagerank", lit(0.0)))
  .withColumn("component", coalesce($"component", lit(-1L)))
  .withColumn("solde_trafic", $"w_in" - $"w_out")

metricsFull.write
  .mode("overwrite")
  .partitionBy("city")
  .parquet(s"$BASE/graphx_out/metrics")

println("[GRAPHX] Métriques exportées -> graphx_out/metrics (partition city)")

// --- Résumé : composantes connexes par ville ---
println("\n[GRAPHX] Composantes connexes (taille par ville) :")
metricsFull.groupBy("city", "component")
  .agg(count("*").as("n_stations"))
  .orderBy("city", "component")
  .show(50, truncate = false)

// --- PageRank top 10 par ville ---
println("\n[GRAPHX] Top 10 PageRank par ville :")
import org.apache.spark.sql.expressions.Window
val w = Window.partitionBy("city").orderBy($"pagerank".desc)
metricsFull.withColumn("rk", row_number().over(w))
  .filter($"rk" <= 10)
  .select("city", "rk", "id", "name", "zone_type", "pagerank")
  .orderBy("city", "rk")
  .show(50, truncate = false)

// --- ShortestPaths vers la gare principale de chaque ville ---
val cities = vdf.select("city").distinct().collect().map(_.getString(0)).sorted

for (city <- cities) {
  val cityVids = vdf.filter($"city" === city).select("vid").rdd
    .map(_.getLong(0)).collect().toSet

  val gv = g.vertices.filter { case (v, _) => cityVids.contains(v) }
  val ge = g.edges.filter { case e =>
    cityVids.contains(e.srcId) && cityVids.contains(e.dstId)
  }
  val gcity = Graph(gv, ge)

  // Gare principale = station 'gare' de plus forte capacité (fallback : 1re station)
  val gareRow = {
    val g1 = vdf.filter($"city" === city)
      .filter($"zone_type".contains("gare"))
      .orderBy($"capacity".desc, $"id")
      .select("vid", "id", "name").take(1)
    if (g1.nonEmpty) g1.head
    else vdf.filter($"city" === city).orderBy("id")
      .select("vid", "id", "name").take(1).head
  }

  val landmark = gareRow.getLong(0)
  println(s"\n[GRAPHX] $city : gare de référence = ${gareRow.getString(2)} " +
          s"(${gareRow.getString(1)}), vid=$landmark")

  // ShortestPaths (lib) : chaque sommet reçoit Map(landmark -> distance)
  val spGraph = ShortestPaths.run(gcity, Seq(landmark))
  val distMap = spGraph.vertices
    .map { case (v, m) => v -> m.getOrElse(landmark, -1) }
    .collect().toMap

  val spRows = cityVids.toSeq.map { v =>
    (v, distMap.getOrElse(v, -1))
  }
  val spDf = spark.createDataFrame(spRows)
    .toDF("vid", "dist_to_landmark")

  val out = metricsFull.filter($"city" === city)
    .join(spDf, Seq("vid"), "left")
    .withColumn("landmark_id", lit(gareRow.getString(1)))
    .withColumn("landmark_name", lit(gareRow.getString(2)))

  out.write.mode("overwrite").parquet(s"$BASE/graphx_out/shortest_paths/ville=$city")

  println(s"[GRAPHX] $city : ${cityVids.size} stations, " +
          s"${distMap.size} distances calculées " +
          s"(max=${if (distMap.isEmpty) -1 else distMap.values.max})")
  out.select("id", "name", "zone_type", "dist_to_landmark")
    .orderBy("dist_to_landmark")
    .show(15, truncate = false)
}

println("\n[GRAPHX] TERMINE")
