#!/usr/bin/env python3
"""
Partie 6 - Visualisation du réseau de stations d'une ville.

Génère un PNG (rapport/captures/partie6_network_<ville>.png) :
- position des stations = latitude/longitude réelles
- taille des sommets proportionnelle au PageRank (GraphX)
- épaisseur des arêtes proportionnelle au nombre de trajets

Usage (dans le conteneur jupyter, matplotlib installé dans l'image) :
    python3 scripts/partie6_viz.py [ville]   # défaut : Casablanca
"""

import sys
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

OUT = "s3a://lake/gold/graph_analysis"


def spark_session():
    return (SparkSession.builder
        .master("spark://spark-master:7077")
        .appName("Pedali-Partie6-Viz")
        .config("spark.driver.host", "jupyter")
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate())


def main():
    city = sys.argv[1] if len(sys.argv) > 1 else "Casablanca"
    spark = spark_session()
    spark.sparkContext.setLogLevel("ERROR")

    # Sommets : positions + PageRank GraphX
    verts = spark.read.parquet(f"{OUT}/prep/vertices") \
        .filter(col("city") == city).collect()
    metrics = spark.read.parquet(f"{OUT}/graphx_out/metrics/") \
        .filter(col("city") == city).collect()
    pr = {m["id"]: m["pagerank"] for m in metrics}

    # Arêtes :Top corridors de la ville
    edges = spark.read.parquet(f"{OUT}/prep/edges") \
        .filter(col("city") == city) \
        .orderBy(col("n_trips").desc()).limit(300).collect()

    lon = np.array([v["longitude"] for v in verts])
    lat = np.array([v["latitude"] for v in verts])
    ids = [v["id"] for v in verts]
    names = [v["name"] for v in verts]
    zt = [v["zone_type"] for v in verts]
    pr_vals = np.array([pr.get(i, 0.0) for i in ids])

    pos = {i: (lo, la) for i, lo, la in zip(ids, lon, lat)}

    fig, ax = plt.subplots(figsize=(12, 10))

    # Arêtes : épaisseur ~ n_trips (normalisée)
    n_max = max(e["n_trips"] for e in edges) if edges else 1
    for e in edges:
        if e["src"] in pos and e["dst"] in pos:
            x0, y0 = pos[e["src"]]
            x1, y1 = pos[e["dst"]]
            w = 0.5 + 4.0 * (e["n_trips"] / n_max)
            ax.plot([x0, x1], [y0, y1], color="steelblue",
                    alpha=0.25, linewidth=w, zorder=1)

    # Sommets : taille ~ PageRank
    pr_min, pr_max = pr_vals.min(), pr_vals.max()
    sizes = 20 + 400 * (pr_vals - pr_min) / (pr_max - pr_min + 1e-9)
    colors = {"gare": "darkred", "centre d'affaires": "darkorange",
              "residentiel": "seagreen", "tourisme": "mediumpurple",
              "universite": "royalblue", "plage": "cyan"}
    for z in set(zt):
        idx = [k for k, t in enumerate(zt) if t == z]
        ax.scatter(lon[idx], lat[idx], s=sizes[idx],
                   c=colors.get(z, "gray"), alpha=0.75,
                   label=z, zorder=2, edgecolors="k", linewidths=0.3)

    # Top 8 PageRank annotés
    top_idx = np.argsort(pr_vals)[-8:][::-1]
    for k in top_idx:
        ax.annotate(names[k], (lon[k], lat[k]), fontsize=7,
                    xytext=(4, 4), textcoords="offset points")

    ax.set_title(f"Réseau Pedali.ma - {city}\n"
                 f"(taille des stations ~ PageRank GraphX, "
                 f"épaisseur des arêtes ~ nombre de trajets)", fontsize=13)
    ax.set_xlabel("Longitude"); ax.set_ylabel("Latitude")
    ax.legend(markerscale=1.5, fontsize=9)
    ax.set_aspect("equal")
    fig.tight_layout()

    path = f"/workspace/rapport/captures/partie6_network_{city.replace(' ', '_')}.png"
    fig.savefig(path, dpi=130)
    print(f"[OK] Visualisation -> {path}")
    spark.stop()


if __name__ == "__main__":
    main()
