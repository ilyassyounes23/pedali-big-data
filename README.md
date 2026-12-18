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

## 5. Commandes de vérification des Parties 1, 2 et 3

### Validation de la Partie 1 (Cluster)
* Ouvrez `http://localhost:8080` dans votre navigateur et vérifiez que **2 Workers** sont affichés à l'état `ALIVE`.
* Vérifiez le topic Kafka :
  ```bash
  docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic trips
  ```
* Lancez le notebook : `notebooks/partie1_cluster_test.ipynb` depuis JupyterLab (`http://localhost:8888`).

### Validation de la Partie 2 (Traitement Batch RDD)
Exécutez le script autonome directement dans le conteneur Jupyter :
```bash
docker exec jupyter python3 scripts/partie2_batch_rdd.py
```
**Résultats attendus :**
* Total événements chargés : **51 017** (50 000 uniques + doublons).
* Trajets terminés (`ENDED`) : **35 533**.
* Chiffre d'affaires global national : **1 637 013.05 MAD**.
* Top 1 station de départ : **`S-CAS-001`** (1 136 départs).
* Vous pouvez également ouvrir et rejouer le notebook interactif `notebooks/partie2_rdd_batch.ipynb`.

### Validation de la Partie 3 (Spark SQL & DataFrames)
Exécutez le script autonome Spark SQL :
```bash
docker exec jupyter python3 scripts/partie3_spark_sql.py
```
**Résultats attendus :**
* Validation des schémas `StructType` sans inférence.
* Chiffre d'affaires DataFrame et SQL identique au RDD à 0.01 MAD près (**1 637 013.05 MAD**).
* Jointure BroadcastHashJoin avec `stations.json` (400 stations) par type de zone (`gare`, `université`, `centre d’affaires`, etc.).
* Benchmark confirmant que Catalyst natif (`when/otherwise`) est ~80% plus rapide que la fonction Python UDF.
* Sauvegarde Parquet partitionnée par `city` dans `s3a://lake/silver/trips_history/` (35 533 lignes vérifiées).
* Vous pouvez également ouvrir et rejouer le notebook interactif `notebooks/partie3_spark_sql.ipynb`.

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
│   └── jupyter/
│       └── Dockerfile                         # Définition de l'image Jupyter PySpark + S3 + Kafka
├── jars/
│   └── .gitkeep                               # Dossier des JARs optionnels pour exécution hors Docker
├── notebooks/
│   ├── partie1_cluster_test.ipynb             # Notebook de validation du cluster Spark & MinIO
│   ├── partie2_rdd_batch.ipynb                # Notebook Batch SparkCore (RDD) exécuté et documenté
│   └── partie3_spark_sql.ipynb                # Notebook Spark SQL & DataFrames exécuté et documenté
├── scripts/
│   ├── producer.py                            # Générateur officiel des trajets (modes file et kafka)
│   ├── partie2_batch_rdd.py                   # Script de calcul distribué SparkCore RDD
│   ├── partie3_spark_sql.py                   # Script de calcul distribué Spark SQL & Parquet
│   ├── verify_pipeline.py                     # Script d'audit et de validation automatique globale
│   └── download_jars.py                       # Script de téléchargement des JARs S3 pour hôte local
└── rapport/
    ├── Rapport_Jalon1_Pedali_Parties_1_2_3.pdf# Rapport PDF compilé Jalon 1 (9 pages, <= 10 pages max)
    ├── rapport_partie1.md                     # Rapport théorique Partie 1 (Architecture & Rôles)
    ├── rapport_partie2.md                     # Rapport technique et expérimental Partie 2
    ├── rapport_partie3.md                     # Rapport technique et expérimental Partie 3
    └── captures/                              # Preuves d'exécution et métriques réelles
        ├── spark_master_ui_2_workers.png      # Capture Web UI Spark Master (2 Workers ALIVE)
        ├── minio_lake_objects.png             # Capture MinIO UI (couches Bronze & Silver)
        ├── minio_bucket_lake_authenticated.png# Capture MinIO UI avec le bucket 'lake'
        ├── minio_login_console.png            # Capture Console de connexion MinIO
        ├── jupyterlab_ui.png                  # Capture JupyterLab opérationnel
        ├── spark_ui_dag_partie2.png           # Visualisation du DAG d'exécution Spark (Partie 2)
        ├── spark_ui_stages_partie2.png        # Détail des Stages et des shuffles (Partie 2)
        ├── spark_ui_dag_partie3.png           # Visualisation du DAG d'exécution Spark SQL (Partie 3)
        ├── spark_ui_stages_partie3.png        # Détail des Stages Spark SQL (Partie 3)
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

## 7. Guide pour Rim : Comment enchaîner sur la Partie 4 (Structured Streaming)

Bonjour Rim ! Les parties 1, 2 et 3 sont validées, testées et reproductibles. Voici exactement la feuille de route pour aborder la **Partie 4 : Ingestion continue et Structured Streaming** selon le cahier des charges du PDF :

### 1. Objectifs de la Partie 4
1. **Publier en continu les événements dans Kafka :**
   Utiliser `scripts/producer.py` en mode `kafka` pour injecter les trajets dans le topic `trips`.
   ```bash
   python scripts/producer.py --mode kafka --speed 2.0
   ```
   *(Le script publie les événements avec les 5% de retard, 2% de doublons, scénarios touristiques et pannes).*

2. **Consommer le flux avec Spark Structured Streaming :**
   Créer un flux de lecture streaming depuis le broker Kafka :
   ```python
   df_stream = spark.readStream \
       .format("kafka") \
       .option("kafka.bootstrap.servers", "kafka:29092") \
       .option("subscribe", "trips") \
       .option("startingOffsets", "latest") \
       .load()
   ```

3. **Parser le JSON et appliquer le Watermarking :**
   * Désérialiser la colonne `value` (binaire) en chaîne de caractères puis appliquer le schéma `StructType` de la Partie 3.
   * Définir un **Watermark de 15 minutes** sur la colonne `event_time` pour tolérer les événements en retard générés par `producer.py` :
     ```python
     .withWatermark("event_time", "15 minutes")
     ```

4. **Dédoublonnage au fil de l'eau (Deduplication) :**
   * Éliminer les doublons simulés sur le couple `(trip_id, status)` dans la limite du watermark :
     ```python
     .dropDuplicatesWithinWatermark(["trip_id", "status"])
     ```

5. **Agrégations fenêtrées en temps réel :**
   * Calculer par fenêtre glissante (ex. fenêtre de 10 minutes glissant toutes les 5 minutes) ou culbutante (tumbling) le nombre de trajets et le chiffre d'affaires par ville.
   * Écrire la sortie en streaming (console pour le debug, ou fichiers Parquet / Delta dans `s3a://lake/silver/streaming_trips/`).

### 2. Fichiers à créer pour la Partie 4
* Créer le notebook : `notebooks/partie4_streaming.ipynb`.
* Rédiger le rapport associé : `rapport/rapport_partie4.md`.

Bon code ! N'hésite pas à relancer `python scripts/verify_pipeline.py` pour valider que ton cluster est toujours opérationnel avant de démarrer tes expérimentations.
