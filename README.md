# Plateforme Big Data pour le service de mobilité partagée : Pedali.ma
**Projet Écosystème Big Data 2 — 5ème année Ingénierie Informatique (EMSI)**  
**Binôme :** Ilyass Younes & Rim Lazrek  
**Encadrant :** Équipe pédagogique Big Data EMSI  

---

## 1. Présentation générale du projet

Ce projet implémente une plateforme Big Data distribuée de bout en bout pour l'ingestion, le traitement distribué (Batch & Streaming) et le stockage analytique d'une flotte de vélos et trottinettes électriques partagés (**Pedali.ma**) déployée dans quatre grandes villes marocaines : **Casablanca, Rabat, Marrakech et Tanger**.

### Architecture globale
* **Bus d'ingestion distribué (Streaming) :** Apache Kafka 3.7 en mode **KRaft** (sans ZooKeeper), avec le topic `trips` partitionné sur 3 partitions.
* **Moteur de calcul distribué :** Apache Spark 3.5 en cluster Standalone (1 Master + 2 Workers indépendants).
* **Data Lake Objet compatible S3 :** MinIO structuré selon l'architecture médaillon (**Bronze** pour le brut, **Silver** pour les données nettoyées et partitionnées en Parquet, **Gold** pour les agrégations métiers).
* **Environnement de développement & Driver :** JupyterLab avec PySpark 3.5, Delta Lake, support Hadoop-AWS/S3A et connecteurs Kafka.

---

## 2. État d'avancement du projet

| Partie | Titre & Description | Statut | Validation & Livrables |
| :--- | :--- | :---: | :--- |
| **Partie 1** | **Cluster & Infrastructure** (Kafka KRaft, Spark Master + 2 Workers, MinIO `lake`, Jupyter) | **TERMINÉE (100%)** | `notebooks/partie1_cluster_test.ipynb`, `rapport/rapport_partie1.md` |
| **Partie 2** | **Traitement Batch SparkCore (RDD)** (50 000 trajets, CA par ville, durées moyennes, Top 5 stations, Lineage `toDebugString`) | **TERMINÉE (100%)** | `notebooks/partie2_rdd_batch.ipynb`, `scripts/partie2_batch_rdd.py`, `rapport/rapport_partie2.md` |
| **Partie 3** | **Spark SQL & DataFrames** (Schémas StructType, jointure avec `stations.json`, UDF vs Catalyst, export Parquet partitionné par `city`, `explain(True)`) | **TERMINÉE (100%)** | `notebooks/partie3_spark_sql.ipynb`, `scripts/partie3_spark_sql.py`, `rapport/rapport_partie3.md` |
| **Partie 4** | **Structured Streaming & Kafka** (Ingestion continue, Watermark 10 min, agrégations ville/statut, Bronze `trips_raw`) | **TERMINÉE (100%)** | `notebooks/partie4_streaming.ipynb`, `scripts/partie4_streaming.py`, `rapport/rapport_partie4.md` |
| **Partie 5** | **Pipeline de production Spark–Kafka** (Dédoublonnage + watermark, enrichissement stations, Silver Parquet, fenêtres tumbling/sliding/session, Gold Delta Lake, reprise sur checkpoint exactly-once) | **TERMINÉE (100%)** | `notebooks/partie5_pipeline.ipynb`, `scripts/partie5_pipeline.py`, `rapport/rapport_partie5.md` |
| **Partie 6** | **GraphX / GraphFrames** (Sommets/arêtes depuis Silver, motifs `find()`, degrés pondérés, PageRank, composantes connexes, plus courts chemins, soldes nets par période, rééquilibrage camions, comparatif GF vs GX) | **TERMINÉE (100%)** | `scripts/partie6_graphframes.py`, `scripts/partie6_graphx.scala`, `scripts/partie6_compare.py`, `scripts/partie6_viz.py`, `notebooks/partie6_resultats.ipynb`, `rapport/rapport_partie6.md` |

---

## 3. Prérequis système & Ports réseau

Avant de lancer le projet, assurez-vous de disposer de :
* **Docker Desktop** (avec moteur WSL 2 sous Windows ou Docker Engine sous Linux/macOS) en cours d'exécution.
* **Docker Compose** v2.20 ou supérieur.
* **Git** pour cloner et versionner le projet.
* **Mémoire RAM recommandée :** 8 Go minimum (16 Go conseillé pour faire tourner Kafka, Spark et MinIO simultanément).

### Versions et dépendances logicielles

| Composant / Dépendance | Version | Rôle |
| :--- | :---: | :--- |
| **Apache Spark / PySpark** | `3.5.0` | Moteur de calcul distribué (SparkCore, Spark SQL, Streaming) |
| **Apache Kafka** | `3.7.0` | Broker KRaft (sans ZooKeeper) et client `kafka-python` |
| **Java OpenJDK** | `11` | Runtime JVM des nœuds Spark Master, Workers et Driver |
| **Hadoop AWS & AWS SDK** | `3.3.4` / `1.12.262` | Connecteurs S3A pour MinIO (`s3a://lake/...`) |
| **MinIO & Client MC** | `pgsty/minio:latest` | Stockage objet compatible S3 (Bronze / Silver / Gold) |
| **Delta Lake (`delta-spark`)** | `3.1.0` | Format transactionnel Lakehouse |
| **GraphFrames (`graphframes-spark3_2.12`)** | `0.9.2` | Analyse de graphes DataFrame/PySpark (motifs, PageRank) |
| **GraphX (`spark-graphx_2.12`)** | `3.5.0` (natif) | Algorithmes de graphes RDD/Scala (`lib.PageRank`, `lib.ShortestPaths`) |
| **JupyterLab & Python** | `3.8` (image spark) | Environnement interactif (`findspark`, `boto3`, `pandas`, `matplotlib`, `graphframes`) |

### Ports réseau utilisés

| Port hôte | Service | Description | Accès Web / Authentification |
| :---: | :--- | :--- | :--- |
| **8080** | Spark Master UI | Surveillance du cluster et des Workers | `http://localhost:8080` (Libre) |
| **7077** | Spark Master RPC | Point de connexion du Driver Spark | `spark://spark-master:7077` |
| **8081** | Spark Worker 1 UI | Surveillance du premier Worker | `http://localhost:8081` (Libre) |
| **8082** | Spark Worker 2 UI | Surveillance du second Worker | `http://localhost:8082` (Libre) |
| **8888** | JupyterLab | Environnement interactif PySpark | `http://localhost:8888` (Sans mot de passe) |
| **9000** | MinIO API S3 | Endpoint S3 du Data Lake | `http://localhost:9000` (`minioadmin` / `minioadmin`) |
| **9001** | MinIO Console | Interface Web d'exploration du Data Lake | `http://localhost:9001` (`minioadmin` / `minioadmin`) |
| **9092** | Apache Kafka | Broker d'événements Kafka (externe) | `localhost:9092` (PLAINTEXT) |
| **4040** | Spark Application UI | DAG, Stages et tâches (actif pendant l'exécution) | `http://localhost:4040` (Libre) |

---

## 4. Guide de démarrage rapide (De zéro à 100%)

### Étape 1 : Cloner le dépôt
```bash
git clone https://github.com/ilyassyounes23/pedali-big-data.git
cd pedali-big-data
```

### Étape 2 : Configurer l'environnement
Copiez le fichier d'exemple pour préparer les variables d'environnement locales :
```bash
cp .env.example .env
```

### Étape 3 : Démarrer l'ensemble des conteneurs
```bash
docker compose up -d
```
> Le démarrage automatique initialise :
> 1. Le broker Kafka et le script `kafka-init` qui crée automatiquement le topic `trips` avec 3 partitions.
> 2. Le Spark Master et ses 2 Workers indépendants.
> 3. MinIO et le script `minio-init` qui crée automatiquement le bucket `lake`.
> 4. Le conteneur JupyterLab avec l'environnement PySpark prêt à l'emploi.

### Étape 4 : Vérifier l'état global en une seule commande
Exécutez notre script d'audit automatisé :
```bash
python scripts/verify_pipeline.py
```
Ce script vérifie automatiquement la santé des conteneurs, les 2 Workers Spark, le topic Kafka à 3 partitions, le bucket MinIO et la présence des jeux de données.

---

## 5. Commandes de validation des six parties

### Partie 1 (Cluster)
* `http://localhost:8080` → 2 Workers `ALIVE` ; `docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic trips` ; notebook `notebooks/partie1_cluster_test.ipynb`.

### Partie 2 (Batch RDD)
```bash
docker exec jupyter python3 scripts/partie2_batch_rdd.py
```
**Résultats attendus :** 51 017 événements, 35 533 `ENDED`, CA national **1 637 013.05 MAD**, Top 1 `S-CAS-001` (1 136 départs).

### Partie 3 (Spark SQL)
```bash
docker exec jupyter python3 scripts/partie3_spark_sql.py
```
**Résultats attendus :** jointure stations, UDF vs Catalyst (~80 % plus rapide en natif), Parquet partitionné `s3a://lake/silver/trips_history/` (35 533 lignes), `explain(True)` dans la sortie.

### Validation de la Partie 4 (Structured Streaming)
```bash
# Producteur Kafka en continu
docker exec -d jupyter python3 scripts/producer.py --mode kafka --rate 20 --bootstrap-servers kafka:29092

# Streaming : micro-batches console + watermark + Bronze
docker exec jupyter python3 scripts/partie4_streaming.py --duration 120
```
**Résultats attendus :** batches `Batch: 0, 1, 2…` en console, agrégations ville/statut par watermark 10 min, écriture `s3a://lake/bronze/trips_raw/`.

### Validation de la Partie 5 (Pipeline de production)
```bash
# Pipeline complet : Silver Parquet + fenêtres + Gold Delta Lake
docker exec jupyter python3 scripts/partie5_pipeline.py --duration 1500
```
**Résultats attendus :** Silver `s3a://lake/silver/trips_clean/` (Parquet partitionné city+date), Gold `s3a://lake/gold/kpi_city_10min/` (table Delta), `DESCRIBE HISTORY` avec versions `STREAMING UPDATE`, reprise exactly-once sur checkpoint.

### Validation de la Partie 6 (GraphX / GraphFrames)
```bash
# GraphFrames (PySpark) : graphe, motifs, degrés, PageRank, soldes, rééquilibrage
docker exec jupyter python3 scripts/partie6_graphframes.py

# GraphX (Scala) : degrees, PageRank, connectedComponents, ShortestPaths
docker exec jupyter /opt/spark/bin/spark-shell \
  --master spark://spark-master:7077 --conf spark.driver.host=jupyter \
  -i /workspace/scripts/partie6_graphx.scala

# Comparaison GF vs GX + visualisation réseau
docker exec jupyter python3 scripts/partie6_compare.py
docker exec jupyter python3 scripts/partie6_viz.py Casablanca
```
**Résultats attendus :** exports sous `s3a://lake/gold/graph_analysis/` (prep, centralite, motifs, corridors, soldes, rebalancing, graphx_in/out, comparaison), 4 composantes connexes = 4 villes, tournées camions, PNG `rapport/captures/partie6_network_Casablanca.png`.

---
## 6. Structure détaillée du dépôt

```text
pedali-big-data/
├── .env.example                               # Variables d'environnement documentées
├── .gitignore                                 # Règles d'exclusion Git (caches, logs, jars lourds)
├── README.md                                  # Le présent guide complet
├── docker-compose.yml                         # Orchestration complète du cluster multi-conteneurs
├── Projet Pedali.pdf                          # Énoncé et cahier des charges officiel du projet
├── data/
│   ├── stations.json                          # Référentiel statique des 400 stations marocaines
│   └── trips_history.jsonl                    # 51 017 événements réels générés (15,34 MiB)
├── docker/
│   ├── spark/
│   │   └── Dockerfile                         # Image Spark : jars S3A, Kafka, Delta Lake 3.1.0, GraphFrames 0.9.2
│   └── jupyter/
│       └── Dockerfile                         # Image Jupyter : PySpark, Delta, kafka-python, GraphFrames (wheel patché py3.8)
├── jars/
│   └── .gitkeep                               # Dossier des JARs optionnels pour exécution hors Docker
├── notebooks/
│   ├── partie1_cluster_test.ipynb             # Notebook de validation du cluster Spark & MinIO
│   ├── partie2_rdd_batch.ipynb                # Notebook Batch SparkCore (RDD) exécuté et documenté
│   ├── partie3_spark_sql.ipynb                # Notebook Spark SQL & DataFrames exécuté et documenté
│   ├── partie4_streaming.ipynb                # Notebook Structured Streaming (micro-batches, watermark)
│   ├── partie5_pipeline.ipynb                 # Notebook pipeline de production (Silver/Gold Delta)
│   ├── partie5_resultats.ipynb                # Notebook résultats Partie 5 (captures : Gold, HISTORY)
│   ├── partie6_resultats.ipynb                # Notebook résultats Partie 6 (captures : graphes)
│   └── partie4/5/6_streaming*.ipynb            # Notebooks d'exécution des scripts partie4/5/6
├── scripts/
│   ├── producer.py                            # Générateur officiel des trajets (modes file et kafka)
│   ├── partie2_batch_rdd.py                   # Script de calcul distribué SparkCore RDD
│   ├── partie3_spark_sql.py                   # Script de calcul distribué Spark SQL & Parquet
│   ├── partie4_streaming.py                   # Script Structured Streaming (micro-batch, watermark)
│   ├── partie5_pipeline.py                    # Pipeline production : Silver Parquet + Gold Delta + checkpoints
│   ├── partie6_graphframes.py                 # GraphFrames : graphe, motifs, degrés, PageRank, soldes, rééquilibrage
│   ├── partie6_finish.py                      # Partie 6 : recalcul des motifs + vérification des scénarios
│   ├── partie6_graphx.scala                   # GraphX Scala : PageRank, composantes, plus courts chemins
│   ├── partie6_compare.py                     # Comparaison GraphFrames vs GraphX (degrés, PageRank)
│   ├── partie6_viz.py                         # Visualisation réseau d'une ville (matplotlib → PNG)
│   ├── gen_rapport_docx.py                    # Générateur du rapport DOCX (page de garde EMSI + placeholders)
│   ├── verify_pipeline.py                     # Script d'audit et de validation automatique globale
│   └── download_jars.py                       # Script de téléchargement des JARs S3 pour hôte local
└── rapport/
    ├── Rapport_Jalon1_Pedali_Parties_1_2_3.pdf# Rapport PDF compilé Jalon 1 (Parties 1-3)
    ├── Rapport_Pedali_BigData.docx            # Rapport DOCX complet 6 parties (à compléter avec captures)
    ├── rapport_final.pdf                      # Version PDF finale du rapport
    ├── rapport_partie1.md                     # Rapport Partie 1 (Architecture & Rôles)
    ├── rapport_partie2.md                     # Rapport Partie 2 (SparkCore RDD)
    ├── rapport_partie3.md                     # Rapport Partie 3 (Spark SQL & DataFrames)
    ├── rapport_partie4.md                     # Rapport Partie 4 (Structured Streaming)
    ├── rapport_partie5.md                     # Rapport Partie 5 (Pipeline production, Delta Lake)
    ├── rapport_partie6.md                     # Rapport Partie 6 (GraphX / GraphFrames)
    └── captures/                              # Preuves d'exécution et métriques réelles
        ├── emsi-logo.png                      # Logo EMSI (page de garde du rapport DOCX)
        ├── partie4_microbatches_capture.txt   # Micro-batches console extraits (Partie 4)
        ├── partie5_gold_capture.txt           # Table Gold + HISTORY + offsets (Partie 5)
        ├── partie5_reprise_A.log              # Run A de reprise sur checkpoint
        ├── partie5_reprise_B.log              # Run B de reprise sur checkpoint
        ├── partie6_capture.txt                # Preuves texte Partie 6 (motifs, PageRank, GX)
        ├── partie6_network_Casablanca.png     # Visualisation du réseau de Casablanca (régénérée par partie6_viz.py)
        ├── p3_1.png / p3_2.png                 # Captures Partie 3 (Spark UI, explain)
        ├── p4_1.png … p4_6.png                 # Captures Partie 4 (micro-batches, watermark)
        ├── p5_1.png … p5_7.png                 # Captures Partie 5 (Gold Delta, HISTORY, reprise)
        ├── p6.png                              # Capture Partie 6 (résultats graphes)
        ├── partie6_graphframes.log            # Log d'exécution GraphFrames
        ├── partie6_graphframes_finish.log     # Log motifs + scénarios
        ├── partie6_graphx.log                 # Log d'exécution GraphX
        ├── partie6_compare.log                # Log de comparaison GF vs GX
        ├── partie6_viz.log                    # Log de visualisation
        ├── partie4_console.log                # Console streaming Partie 4
        ├── partie5_run1.log / run2.log        # Runs du pipeline Partie 5
        ├── partie5_reprise_A/B/C.log          # Runs de reprise sur checkpoint
        ├── spark_master_ui_2_workers.png      # Capture Web UI Spark Master (2 Workers ALIVE)
        ├── minio_lake_objects.png             # Capture MinIO UI (couches Bronze & Silver)
        ├── minio_bucket_lake_authenticated.png# Capture MinIO UI avec le bucket 'lake'
        ├── minio_login_console.png            # Capture Console de connexion MinIO
        ├── jupyterlab_ui.png                  # Capture JupyterLab opérationnel
        ├── spark_ui_dag_partie2.png           # Visualisation du DAG d'exécution Spark (Partie 2)
        ├── spark_ui_stages_partie2.png        # Détail des Stages et des shuffles (Partie 2)
        ├── spark_ui_jobs_partie2.png          # Liste des jobs Spark exécutés
        ├── spark_ui_storage_partie2.png       # État du cache mémoire RDD (2.5 MiB)
        ├── explain_plan_partie3.txt           # Sortie intégrale de df.explain(True)
        ├── minio_mc_ls.txt                    # Sortie mc ls --recursive local/lake/
        ├── kafka_topic_describe.txt           # Sortie describe du topic Kafka
        ├── docker_compose_ps.txt              # Statut des conteneurs
        ├── partie2_metrics.json               # Métriques exportées de la Partie 2
        └── partie3_metrics.json               # Métriques exportées de la Partie 3
```

---

## 7. Projet terminé — état final et soutenance

Les **6 parties du projet sont terminées et vérifiées** : cluster (Partie 1), batch RDD (2), Spark SQL (3), Structured Streaming (4), pipeline de production Silver→Gold Delta Lake avec reprise exactly-once (5), et analyse de graphes GraphFrames + GraphX avec rééquilibrage (6).

### Synthèse des livrables

| Livrable | Emplacement |
| :--- | :--- |
| Code Python/Scala de toutes les parties | `scripts/` + `notebooks/` |
| Rapports par partie | `rapport/rapport_partie1.md` → `rapport_partie6.md` |
| Rapport PDF Jalon 1 | `rapport/Rapport_Jalon1_Pedali_Parties_1_2_3.pdf` |
| Rapport DOCX complet (6 parties) | `rapport/Rapport_Pedali_BigData.docx` — **à compléter avec les captures** |
| Exports Parquet/Delta du lake | `s3a://lake/bronze/`, `silver/`, `gold/` (+ `gold/graph_analysis/`) |
| Preuves d'exécution | `rapport/captures/` |

### Avant la soutenance

1. **Compléter les captures** dans `Rapport_Pedali_BigData.docx` (13 figures demandées par le sujet : Spark Master UI, DAG/stages, `explain(True)`, micro-batches console, `mc ls` du lake, `DESCRIBE HISTORY`, `kafka-consumer-groups`, modèle du graphe, motifs, PageRank GraphX, stations à rééquilibrer, comparaison degrés, visualisation + exports Parquet).
2. **Régénérer le DOCX** si besoin : `python scripts/gen_rapport_docx.py`.
3. **Relancer la démo** : `python scripts/verify_pipeline.py` puis les commandes de la section 5 — le pipeline repart sur ses checkpoints sans perte de données.

Bon courage pour la soutenance !
