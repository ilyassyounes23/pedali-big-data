#!/usr/bin/env python3
"""
Partie 6 - Comparaison GraphX (Scala) vs GraphFrames (PySpark).

Sur un même sous-graphe (Casablanca), rapproche les degrés et le PageRank
produits par les deux API et exporte le résultat en Parquet.

Usage (dans le conteneur jupyter) :
    python3 scripts/partie6_compare.py
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import col, corr, abs as spark_abs

OUT = "s3a://lake/gold/graph_analysis"
CITY = "Casablanca"


def spark_session():
    return (SparkSession.builder
        .master("spark://spark-master:7077")
        .appName("Pedali-Partie6-Comparaison")
        .config("spark.driver.host", "jupyter")
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate())


def main():
    spark = spark_session()
    spark.sparkContext.setLogLevel("ERROR")

    # GraphFrames : centralite/ville=Casablanca (id, inDegree, outDegree,
    # w_in, w_out, pagerank GF)
    gf = spark.read.parquet(f"{OUT}/centralite/ville={CITY}") \
        .select("id", "name", "zone_type",
                col("inDegree").alias("gf_in_deg"),
                col("outDegree").alias("gf_out_deg"),
                col("w_in").alias("gf_w_in"),
                col("w_out").alias("gf_w_out"),
                col("pagerank").alias("gf_pagerank"))

    # GraphX : graphx_out/metrics/ville=... -> partition city=Casablanca
    gx = spark.read.parquet(f"{OUT}/graphx_out/metrics/") \
        .filter(col("city") == CITY) \
        .select("id", "name",
                col("in_degree").alias("gx_in_deg"),
                col("out_degree").alias("gx_out_deg"),
                col("degree").alias("gx_degree"),
                col("w_in").alias("gx_w_in"),
                col("w_out").alias("gx_w_out"),
                col("pagerank").alias("gx_pagerank"),
                "component", "solde_trafic")

    cmp = gf.join(gx, ["id", "name"], "inner") \
        .withColumn("deg_diff", spark_abs(col("gf_in_deg") + col("gf_out_deg")
                                          - col("gx_degree"))) \
        .withColumn("pr_diff", spark_abs(col("gf_pagerank") - col("gx_pagerank")))

    print(f"[INFO] Stations comparées ({CITY}) : {cmp.count()}")

    print("\n=== Corrélations GraphFrames vs GraphX ===")
    cmp.select(
        corr("gf_in_deg", "gx_in_deg").alias("corr_in_deg"),
        corr("gf_out_deg", "gx_out_deg").alias("corr_out_deg"),
        corr("gf_pagerank", "gx_pagerank").alias("corr_pagerank"),
        F.max("deg_diff").alias("max_deg_diff"),
        F.max("pr_diff").alias("max_pr_diff"),
        F.avg("deg_diff").alias("avg_deg_diff"),
        F.avg("pr_diff").alias("avg_pr_diff"),
    ).show(truncate=False)

    print("=== Top 10 PageRank : GraphFrames vs GraphX ===")
    cmp.orderBy(col("gx_pagerank").desc()).limit(10) \
        .select("id", "name", "zone_type",
                "gf_pagerank", "gx_pagerank", "pr_diff") \
        .show(truncate=False)

    print("=== Écarts de degrés (in+out GF vs degree GX) ===")
    cmp.groupBy("deg_diff").count().orderBy("deg_diff").show(15)

    cmp.write.mode("overwrite").parquet(f"{OUT}/comparaison_deg_pagerank")
    print(f"[INFO] Comparaison exportée -> {OUT}/comparaison_deg_pagerank")
    spark.stop()


if __name__ == "__main__":
    main()
