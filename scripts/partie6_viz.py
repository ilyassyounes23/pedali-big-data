#!/usr/bin/env python3
"""
Partie 6 - Visualisation du réseau de stations d'une ville.

Génère deux PNG (rapport/captures/) :
- partie6_network_<ville>.png       : top 50 corridors (avec flèches de sens)
- partie6_network_<ville>_nohub.png : mêmes corridors sans la station hub

Usage (dans le conteneur jupyter, matplotlib installé dans l'image) :
    python3 scripts/partie6_viz.py [ville]   # défaut : Casablanca
"""

import sys
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as ssum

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


COLORS = {"gare": "#c0392b", "centre d'affaires": "#e67e22",
          "residentiel": "#27ae60", "tourisme": "#8e44ad",
          "universite": "#2980b9", "plage": "#16a085"}


def render(city, verts, pr, edges, title_suffix, path):
    lon = np.array([v["longitude"] for v in verts])
    lat = np.array([v["latitude"] for v in verts])
    ids = [v["id"] for v in verts]
    names = [v["id"] for v in verts]  # rempli plus bas avec display names
    disp = {v["id"]: v["name"] for v in verts}
    zt = [v["zone_type"] for v in verts]
    pr_vals = np.array([pr.get(i, 0.0) for i in ids])
    pos = {i: (lo, la) for i, lo, la in zip(ids, lon, lat)}

    fig, ax = plt.subplots(figsize=(13, 11))

    n_max = max(e["n_trips"] for e in edges) if edges else 1
    n_min = min(e["n_trips"] for e in edges) if edges else 0
    for e in edges:
        if e["src"] in pos and e["dst"] in pos:
            x0, y0 = pos[e["src"]]
            x1, y1 = pos[e["dst"]]
            ratio = (e["n_trips"] - n_min) / (n_max - n_min + 1e-9)
            w = 1.0 + 5.0 * ratio
            shade = 0.35 + 0.45 * ratio
            col_rgba = (0.15, 0.35, 0.65, shade)
            ax.annotate("", xy=(x1, y1), xytext=(x0, y0),
                        arrowprops=dict(arrowstyle="-|>", color=col_rgba,
                                        lw=w, shrinkA=4, shrinkB=4,
                                        mutation_scale=10 + 14 * ratio),
                        zorder=1)

    pr_min, pr_max = pr_vals.min(), pr_vals.max()
    sizes = 60 + 900 * (pr_vals - pr_min) / (pr_max - pr_min + 1e-9)
    for z in set(zt):
        idx = [k for k, t in enumerate(zt) if t == z]
        ax.scatter(lon[idx], lat[idx], s=sizes[idx],
                   c=COLORS.get(z, "gray"), alpha=0.9,
                   label=z, zorder=2, edgecolors="white", linewidths=0.6)

    # Top 8 PageRank + nom du hub explicitement
    top_idx = np.argsort(pr_vals)[-8:][::-1]
    for k in top_idx:
        ax.annotate(disp[ids[k]], (lon[k], lat[k]), fontsize=8,
                    xytext=(4, 4), textcoords="offset points",
                    fontweight="bold")
    if title_suffix == "":
        # hub = src de la plus forte arête
        hub_id = edges[0]["src"] if edges else None
        if hub_id in pos:
            hx, hy = pos[hub_id]
            ax.annotate(f"HUB : {disp.get(hub_id, hub_id)} ({hub_id})",
                        (hx, hy), fontsize=9, fontweight="bold",
                        color="#b03a2e",
                        xytext=(12, 18), textcoords="offset points",
                        bbox=dict(facecolor="white", alpha=0.9,
                                  edgecolor="none"), zorder=10)

    ax.set_title(f"Réseau Pedali.ma — {city}{title_suffix}\n"
                 f"Top 50 corridors par nombre de trajets (flèches = sens) | "
                 f"taille des stations ~ PageRank GraphX", fontsize=14)
    ax.set_xlabel("Longitude", fontsize=11)
    ax.set_ylabel("Latitude", fontsize=11)
    ax.tick_params(labelsize=9)
    ax.legend(markerscale=0.4, fontsize=9, framealpha=0.9,
              edgecolor="gray", loc="upper left",
              bbox_to_anchor=(1.01, 1))
    ax.grid(True, alpha=0.25, linewidth=0.5)
    ax.set_axisbelow(True)
    ax.set_aspect("equal")
    fig.tight_layout()
    fig.savefig(path, dpi=200, bbox_inches="tight")
    print(f"[OK] {path}")


def main():
    city = sys.argv[1] if len(sys.argv) > 1 else "Casablanca"
    spark = spark_session()
    spark.sparkContext.setLogLevel("ERROR")

    verts = spark.read.parquet(f"{OUT}/prep/vertices") \
        .filter(col("city") == city).collect()
    metrics = spark.read.parquet(f"{OUT}/graphx_out/metrics/") \
        .filter(col("city") == city).collect()
    pr = {m["id"]: m["pagerank"] for m in metrics}

    edges_df = spark.read.parquet(f"{OUT}/prep/edges") \
        .filter(col("city") == city)
    edges_all = edges_df.orderBy(col("n_trips").desc()).limit(50).collect()

    base = f"/workspace/rapport/captures/partie6_network_{city.replace(' ', '_')}"
    render(city, verts, pr, edges_all, "", f"{base}.png")

    # Figure 2 : top 50 corridors SANS la station hub (requête dédiée,
    # sinon les 50 premières arêtes sont toutes issues du hub)
    hub = edges_all[0]["src"] if edges_all else None
    sans_hub = edges_df.filter((col("src") != hub) & (col("dst") != hub)) \
        .orderBy(col("n_trips").desc()).limit(50).collect()
    render(city, verts, pr, sans_hub,
           " — hors hub (épaisseurs non comparables avec la figure précédente)",
           f"{base}_nohub.png")
    spark.stop()


if __name__ == "__main__":
    main()
