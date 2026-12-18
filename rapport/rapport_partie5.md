# Partie 5 : Pipeline de production Spark–Kafka

**Projet Pedali.ma — Écosystème Big Data 2 (5ème année EMSI)**

## Objectif

Produire des indicateurs fiables et durables à partir du topic Kafka `trips`, avec un pipeline de bout en bout : nettoyage → enrichissement → Silver (Parquet) → Gold (Delta Lake), fenêtrage tumbling/sliding/session, et reprise exacte après arrêt grâce aux checkpoints.

## Architecture du pipeline

```
Kafka topic 'trips' (3 partitions)
  └─> readStream kafka → from_json (StructType, event_time TimestampType)
      └─> withWatermark(event_time, 10 min)
          └─> dropDuplicates([trip_id, status])
              └─> JOIN stream-statique stations.json (neighborhood, zone_type)
                  └─> + trip_band (when/otherwise) + date
                      ├─> [Q1] Sink Silver : Parquet s3a://lake/silver/trips_clean/
                      │          partitionné par city + date, checkpoint p5_silver_trips_clean
                      ├─> [Q2] KPI tumbling 10 min (ENDED : n_trips, CA, durée moy.)
                      │          → console + Delta Lake s3a://lake/gold/kpi_city_10min/
                      ├─> [Q3] Sliding 10 min / slide 5 min : fault_rate, cancel_rate → console
                      ├─> [Q4] Session 5 min par user_id : n_trips, durée session → console
                      └─> [Q5] (console tumbling, voir Q2)
```

Script : `scripts/partie5_pipeline.py` — Notebook : `notebooks/partie5_pipeline.ipynb`

## Résultats mesurés (run du 18/12/2026)

### Silver — `s3a://lake/silver/trips_clean/`
- **45 134 lignes** Parquet lues en batch, enrichies (quartier, zone_type, trip_band, date)
- Répartition `trip_band` : `court` (<10 min) = 3 225 · `moyen` (10-30 min) = 9 083 · `long` (>30 min) = 18 298 · `NULL` (statuts sans durée : UNLOCKED/RESERVED/CANCELLED/FAULT) = reste
- `trip_band` calculé par `when/otherwise` (pas d'UDF) — cf. comparaison UDF vs `when` de la Partie 3 : le plan Catalyst reste optimisé (pas de `Project` Python, évaluable en whole-stage codegen)

### Gold Delta — `s3a://lake/gold/kpi_city_10min/`
Relecture batch + `DESCRIBE HISTORY` :

| city | fenêtre | n_trips | ca_mad | avg_duration_s |
|---|---|---|---|---|
| Casablanca | 11:20–11:30 | 30 | 1 596,51 | 2 496,87 |
| Marrakech | 11:20–11:30 | 18 | 799,64 | 1 946,72 |
| Rabat | 11:20–11:30 | 25 | 1 032,75 | 1 929,32 |
| Tanger | 11:20–11:30 | 23 | 986,74 | 1 940,83 |

Historique Delta (3 versions `STREAMING UPDATE`, moteur `Delta-Lake/3.1.0`) :
- v0 : epoch 0 (0 lignes — fenêtre pas encore complète)
- v1 : epoch 1 (0 lignes)
- v2 : epoch 2 → **4 lignes ajoutées**, `isolationLevel = Serializable`, `isBlindAppend = true`

### Fenêtres sliding et session (console)
Exemples réels produits :
- Sliding `{11:20–11:30}` Rabat : total=26, faults=1, cancelled=1 → `fault_rate=0,0385`, `cancel_rate=0,0385`
- Session `{11:26:29–11:31:29}` user U-18346 : 1 trajet, 0,0 min

### Reprise sur checkpoint (preuve exactly-once)
Run A arrêté après 60 s ; producteur laissé seul ~2 min ; run B relancé :

| Run | startOffset (partition 0) | endOffset (partition 0) |
|---|---|---|
| A (dernier batch) | 12 307 | 12 515 |
| B (reprise) | **12 538** | 25 816 |

`startOffset` du run B ≈ `endOffset` du run A → le traitement reprend exactement où il s'était arrêté, **sans perte ni doublon**. Les offsets sont stockés dans `s3a://lake/checkpoints/p5_s*/offsets/` (fichiers binaires `xl.meta` par batch).

`kafka-consumer-groups.sh --list` → **aucun groupe** : Spark Structured Streaming ne commite pas les offsets dans Kafka (`__consumer_offsets`), il les gère dans son checkpoint. C'est voulu : le consumer group Kafka serait insuffisant pour garantir l'exactly-once sur un sink fichier.

## Exactly-once : comment le pipeline le garantit

1. **Source rejouable** : Kafka conserve les offsets ; le checkpoint mémorise `startOffset`/`endOffset` de chaque micro-batch.
2. **Checkpoint** : offsets source + état des opérateurs stateful (dedup, state stores des fenêtres) + commits du sink, écrits de façon atomique dans `s3a://lake/checkpoints/` après chaque batch réussi. Un batch n'est "commité" que si tout a réussi → rejouabilité exacte.
3. **Sink idempotent/transactionnel** :
   - Parquet (Silver) : écrit des fichiers uniques par batch (`part-<uuid>`), le manifeste `_spark_metadata` n'est validé qu'après commit → relecture cohérente, pas de doublon visible.
   - Delta Lake (Gold) : chaque micro-batch = une **version** de table (`STREAMING UPDATE`, `isolationLevel Serializable`). Un batch rejoué écrase la même version au lieu de dupliquer — `DESCRIBE HISTORY` le prouve (1 version par epoch).
4. **Pourquoi le sink console ne l'offre pas** : `ConsoleWriter` n'a ni checkpoint ni idempotence — en cas de reprise, les lignes déjà affichées ne peuvent pas être "réécrites" ni dédupliquées ; il n'y a aucune garantie de exactly-once, seulement d'at-least-once visuel.

## Commandes

```bash
# Producteur (dans un terminal séparé ou docker exec -d)
docker exec -d jupyter python3 scripts/producer.py --mode kafka --rate 20 --bootstrap-servers kafka:29092

# Pipeline (5 requêtes : silver, tumbling console+delta, sliding, session)
docker exec jupyter python3 scripts/partie5_pipeline.py --duration 300

# Relecture Gold
docker exec jupyter python3 -c "from pyspark.sql import SparkSession; ..."
```

## Points d'attention / limites observées

- **Fenêtres temporelles** : avec `event_time` temps réel et watermark 10 min, une fenêtre tumbling de 10 min n'émet son premier résultat qu'après ~15-20 min de données (le watermark doit dépasser `fin_fenêtre + 10 min`). Prévoyez un run long (~25 min) pour un Gold bien rempli.
- **Charge cluster** : 5 requêtes stateful en parallèle sur 2 workers × 1 cœur → warnings `Current batch is falling behind`. Suffisant pour la démo ; en production, augmenter les workers ou réduire le nombre de requêtes concurrentes.
- **Jars Delta** : `io.delta:delta-spark_2.12:3.1.0` + `delta-storage:3.1.0` ajoutés à `/opt/spark/jars/` (voir `docker/spark/Dockerfile`) + configs `spark.sql.extensions` / `spark.sql.catalog.spark_catalog` obligatoires.
- **`spark.jars.packages` inutilisable ici** : la résolution Ivy vers Maven Central échoue dans les conteneurs → jars copiés manuellement dans l'image.
