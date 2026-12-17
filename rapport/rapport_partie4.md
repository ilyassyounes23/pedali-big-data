# Partie 4 : Structured Streaming depuis Kafka

## 1. Mise en place technique

L'environnement de la Partie 1 est réutilisé tel quel : Kafka KRaft (topic `trips`, 3 partitions), Spark Standalone (1 Master + 2 Workers), MinIO et le conteneur Jupyter.

Le flux est produit en continu par `scripts/producer.py` en mode Kafka :

```bash
docker exec jupyter python3 scripts/producer.py --mode kafka --rate 20 --bootstrap-servers kafka:29092
```

Le script `scripts/producer.py` publie ~20 événements/seconde en JSON et simule les cas réels : ~5 % d'événements en retard (jusqu'à 15 minutes), ~2 % de doublons, flux pendulaires, station qui se vide, boucle touristique et véhicule défaillant.

Côté Spark, `scripts/partie4_streaming.py` (ou `notebooks/partie4_streaming.ipynb`) ouvre **trois requêtes Structured Streaming en parallèle** sur la même `SparkSession` :

1. **Sink console brut** — `df_raw.selectExpr("CAST(value AS STRING)")` affiché en `outputMode("append")`, trigger `processingTime="10 seconds"`.
2. **Sink Bronze** — le même JSON écrit dans `s3a://lake/bronze/trips_raw/` (format texte) avec checkpoint dédié `s3a://lake/checkpoints/bronze_trips_raw`.
3. **Agrégation à état** — `from_json` avec le `StructType` de la Partie 3 (`event_time` en `TimestampType`), puis `.withWatermark("event_time", "10 minutes")` et `groupBy("city", "status").count()` affiché en `outputMode("complete")`.

```python
df_raw = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:29092") \
    .option("subscribe", "trips") \
    .option("startingOffsets", "latest") \
    .load()

df_events = df_raw.select(from_json(col("value").cast("string"), trips_schema()).alias("e")) \
    .select("e.*") \
    .withWatermark("event_time", "10 minutes")
```

> **Note infrastructure :** le connecteur Kafka pour Spark 3.5 n'est pas inclus dans la distribution binaire. Les jars `spark-sql-kafka-0-10_2.12`, `spark-streaming-kafka-0-10_2.12`, `spark-token-provider-kafka-0-10_2.12`, `kafka-clients-3.4.1` et `commons-pool2-2.11.1` ont été ajoutés à `/opt/spark/jars` via `docker/spark/Dockerfile`.

## 2. Résultats observés

### 2.1 Sink console (micro-batches)

Pendant ~120 secondes d'observation à ~20 msg/s, le console a affiché plusieurs micro-batches successifs. Exemple de batch réel (batch 5, 388 lignes) :

```text
Batch: 5
+--------------------------------------------------------------------------------------------------------------------------------+
|json_line                                                                                                                       |
+--------------------------------------------------------------------------------------------------------------------------------+
|{"trip_id": "T-00025962", "user_id": "U-18274", "vehicle_id": "V-SC-0634", "vehicle_type": "SCOOTER", ... "status": "ENDED", ...}|
|{"trip_id": "T-00025965", "user_id": "U-90921", "vehicle_id": "V-SC-0125", "vehicle_type": "SCOOTER", ... "status": "UNLOCKED"} |
|{"trip_id": "T-00025979", "user_id": "U-49177", "vehicle_id": "V-SC-0466", "vehicle_type": "SCOOTER", ... "status": "ENDED",  ...} |
|{"trip_id": "T-00026009", "user_id": "U-96298", "vehicle_id": "V-SC-0234", "vehicle_type": "SCOOTER", ... "event_time": "16:55:11Z"}|
+--------------------------------------------------------------------------------------------------------------------------------+
only showing top 20 rows
```

La dernière ligne illustre un **événement en retard** : `event_time = 16:55:11` reçu dans un batch à ~17:05:42 (~10,5 minutes de retard).

### 2.2 Métriques des requêtes (lastProgress)

| Requête | Lignes traitées | Débit source | offsetsBehindLatest |
|---|---|---|---|
| Console brut | 388 / batch | ~19,4 rows/s | 0 |
| Bronze `s3a` | 415 / batch | ~19,4 rows/s | 0 |
| Counts (complete) | 1 233 lignes (batch rattrapage) | ~18,9 rows/s | 0 |

Le consumer reste **à jour** (`maxOffsetsBehindLatest = 0`) : le pipeline suit le producteur sans retard croissant.

### 2.3 Écriture Bronze dans MinIO

Le sink fichier a produit les objets attendus dans `lake/bronze/trips_raw/` :

```text
bronze/trips_raw/_spark_metadata/0 ... /4        (métadonnées de batch)
bronze/trips_raw/part-00000-*.txt                (fichiers JSON, un par micro-batch)
```

Chaque micro-batch correspond à un `part-*.txt` horodaté par le checkpoint — la reprise après arrêt réécrit le batch sans doublon.

### 2.4 Watermark et événements en retard

La progression de la requête d'agrégation expose l'état du watermark :

```json
"eventTime": {
  "avg": "2026-12-17T17:04:34Z",
  "max":  "2026-12-17T17:05:30Z",
  "min":  "2026-12-17T16:49:57Z",
  "watermark": "2026-12-17T16:54:25Z"
},
"stateOperators": [{
  "operatorName": "stateStoreSave",
  "numRowsTotal": 20, "numRowsUpdated": 20,
  "numRowsDroppedByWatermark": 0,
  "memoryUsedBytes": 86296
}]
```

* Le watermark (`max(event_time) - 10 min`) a progressé de `16:49` à `16:54` pendant l'expérience.
* L'événement `event_time = 16:55:11` reçu à ~17:05 est **postérieur au watermark** → il est accepté dans l'agrégation.
* Un événement en retard de **plus de 10 minutes** par rapport au `max(event_time)` observé serait comptabilisé dans `numRowsDroppedByWatermark` et exclu des compteurs ville/statut — tout en restant présent dans le sink Bronze brut. C'est le compromis classique : le Bronze conserve 100 % des données, les agrégations à état restent bornées en mémoire.

## 3. Réponses aux questions du cahier des charges

### Source → transformation → sink (table infinie)

Structured Streaming modélise le flux comme une **table infinie** : chaque micro-batch ajoute des lignes. La requête déclarative est découpée en trois blocs — la **source** (ici `KafkaV2[Subscribe[trips]]`, offsets gérés par Spark), les **transformations** lazy (`select`, `from_json`, `withWatermark`, `groupBy`) et le **sink** (console, fichiers, Delta). Le moteur calcule automatiquement le plan d'exécution et la récupération d'état à chaque trigger.

### Micro-batch vs traitement continu

| | Micro-batch (`processingTime`) | Continu (`continuous`) |
|---|---|---|
| Granularité | Batch de quelques secondes | Enregistrement par enregistrement (~1 ms) |
| Tolérance aux pannes | Exactly-once possible (checkpoint + offsets) | Non (au mieux effectively-once) |
| Agrégations à état | Supportées (watermark, state store) | Non supportées |
| Usage | Production, analytiques | Latence ultra-faible, cas simples |

Le projet utilise le micro-batch : c'est le seul mode garantissant l'exactly-once avec des agrégations fenêtrées.

### Modes de sortie

* **append** — n'émet que les nouvelles lignes (inserts) : adapté au Bronze brut et au console JSON.
* **update** — n'émet que les lignes dont le résultat agrégé a changé.
* **complete** — réémet tout le résultat à chaque trigger : simple à lire en console pour un petit nombre de groupes (20 lignes city × status ici).

## 4. Observations et limites

* À ~20 msg/s et 2 workers de 2 cœurs / 1 Go, le pipeline tient le débit avec `offsetsBehindLatest = 0` ; le goulot est le sink console et l'écriture S3A, pas Kafka.
* Le `groupBy` à état utilise 200 partitions de state store (~86 Ko en mémoire) : le watermark empêche la croissance illimitée de l'état.
* Les 3 requêtes partagent le même `df_raw` mais ont chacune leur propre progression et checkpoint — elles consomment le topic indépendamment (3 consumer groups implicites), ce qui multiplie la lecture Kafka par 3. En production, on factoriserait en une seule requête chaînant Bronze + agrégat.

## 5. Fichiers produits

* `scripts/partie4_streaming.py` — version script autonome (`--duration`, `--bootstrap`, `--topic`).
* `notebooks/partie4_streaming.ipynb` — version interactive.
* `lake/bronze/trips_raw/` — flux brut JSON horodaté par micro-batch.
* `lake/checkpoints/bronze_trips_raw/` — offsets Kafka + métadonnées de batch.
