## Plateforme Big Data pour un service de mobilité partagée : suivi des trajets en temps réel et analyse du réseau de stations avec Apache Spark, Kafka, GraphX et GraphFrames

## Table des matières

1. [Introduction](#1-introduction)
   - 1.1 Contexte du Projet
   - 1.2 Objectifs pédagogiques
2. [Données et environnement](#2-données-et-environnement)
   - 2.1 Description des données
   - 2.2 Architecture mise en place
   - 2.3 Environnement technique
3. [Travail demandé](#3-travail-demandé)
   - 3.1 Partie 1 : Mise en place du cluster et positionnement
   - 3.2 Partie 2 : Traitement batch avec SparkCore (RDD)
   - 3.3 Partie 3 : Spark SQL et DataFrames
   - 3.4 Partie 4 : Structured Streaming depuis Kafka
   - 3.5 Partie 5 : Pipeline de production Spark–Kafka
   - 3.6 Partie 6 : Analyse de graphes avec GraphX et GraphFrames
4. [Délivrable et date de rendu](#4-délivrable-et-date-de-rendu)
   - 4.1 Éléments à rendre

---

## 1 Introduction

### 1.1 Contexte du Projet

Le projet consiste à concevoir et déployer une plateforme Big Data pour un service de vélos et trottinettes en libre-service, **Pedali.ma** (entreprise fictive), présent à Casablanca, Rabat, Marrakech et Tanger. La plateforme doit analyser presque en temps réel les trajets effectués par les usagers entre les stations du réseau. L'application mobile et les bornes reposent sur une API Spring Boot et PostgreSQL et produisent des événements métier liés, par exemple, à la réservation, au déverrouillage, à la fin d'un trajet, à son annulation ou au signalement d'une panne. L'objectif est d'obtenir une vue analytique par ville, par station et par type de véhicule sans surcharger la base transactionnelle PostgreSQL.

Les événements sont publiés dans Apache Kafka, puis traités de manière distribuée avec Apache Spark (SparkCore, Spark SQL, DataFrames et Structured Streaming). Le système calcule des indicateurs de volume, de durée, de chiffre d'affaires, de taux de pannes et des métriques sur des fenêtres temporelles ; les résultats sont conservés au format Parquet et consultables dans un tableau de bord d'exploitation. Une analyse complémentaire avec **GraphX** et **GraphFrames** doit modéliser le réseau stations–trajets, identifier les stations les plus centrales, étudier les motifs de déplacement (allers-retours, boucles, corridors) et repérer les stations en déséquilibre qui nécessitent un rééquilibrage de la flotte.

Le résultat recherché est une preuve de concept reproductible qui montre la collecte, le traitement distribué, l'analyse de graphes et la restitution d'indicateurs exploitables, avec mesure du débit, de la latence, des temps de requêtes et de la reprise après panne. Cette chaîne analytique complète le système opérationnel, sans remplacer PostgreSQL. Le projet est réalisé en **binôme**.

> **Chaîne analytique :** Pedali (API / PostgreSQL) → Kafka → Spark Streaming → GraphX et GraphFrames → Parquet / Tableau de bord d'exploitation

### 1.2 Objectifs pédagogiques

Ce projet évalue l'ensemble des notions du module, ainsi que l'analyse de graphes avec GraphX et GraphFrames :

| Partie | Chapitre | Notions évaluées |
|--------|----------|------------------|
| Partie 1 | Introduction et positionnement | Architecture Master/Worker, Driver/Executor, SparkContext, limites de MapReduce |
| Partie 2 | SparkCore et modèle RDD | Création de RDD, map, filter, reduceByKey, actions, lineage, DAG |
| Partie 3 | Spark SQL et DataFrames | DataFrame vs RDD, jointures, UDF, JSON/Parquet, EXPLAIN, Catalyst, Spark UI |
| Partie 4 | Structured Streaming | Kafka vers Structured Streaming, table infinie, micro-batch, watermarking |
| Partie 5 | Intégration Spark–Kafka et production | Consumer groups, offsets, exactly-once, fenêtres tumbling/sliding/session, sink Parquet, Delta Lake |
| Partie 6 | Analyse de graphes avec GraphX et GraphFrames | Sommets, arêtes pondérées, graphe orienté stations–trajets, motifs, degrés, PageRank, composantes connexes, plus courts chemins |

---

## 2 Données et environnement

### 2.1 Description des données

Deux sources de données sont utilisées :

- **Flux trajets (Kafka)** : un événement JSON par changement d'état d'un trajet (`RESERVED`, `UNLOCKED`, `ENDED`, `CANCELLED`, `FAULT_REPORTED`).
- **Référentiel stations** (fichier statique `stations.json`, 400 lignes) : identifiant, nom, ville, quartier, type de zone (gare, université, plage, centre d'affaires, résidentiel, tourisme…), capacité en bornes, latitude, longitude.

Chaque événement du flux `trips` contient notamment :

```json
{
  "trip_id": "T-00078214",
  "user_id": "U-20418",
  "vehicle_id": "V-EB-0931",
  "vehicle_type": "EBIKE",
  "start_station": "S-CAS-042",
  "end_station": "S-CAS-117",
  "city": "Casablanca",
  "status": "ENDED",
  "duration_s": 1260,
  "distance_km": 4.7,
  "battery_pct": 38,
  "price_mad": 18.50,
  "event_time": "2026-11-15T08:14:32Z"
}
```

Le champ `vehicle_type` vaut `BIKE`, `EBIKE` ou `SCOOTER`. Les champs `end_station`, `duration_s`, `distance_km` et `price_mad` ne sont renseignés que pour le statut `ENDED` (ils valent `null` sinon) ; `battery_pct` vaut `null` pour les vélos classiques.

Le générateur fourni (`producer.py`) simule volontairement des cas réels : environ 5 % d'événements en retard (jusqu'à 15 minutes, borne ou téléphone hors réseau), environ 2 % de doublons (même `trip_id` et même `status`) et quelques scénarios injectés : des flux pendulaires (quartiers résidentiels → centres d'affaires le matin, sens inverse le soir), une station qui se vide en continu sans être réapprovisionnée, une boucle touristique A → B → C → A à Marrakech et un véhicule qui accumule les signalements de panne.

### 2.2 Architecture mise en place

Le pipeline repose sur les composants suivants :

- `producer.py` : générateur Python qui publie les trajets dans le topic Kafka `trips` ;
- **Apache Kafka** : bus de messages (3 partitions) ;
- **Apache Spark 3.5** : un Master et deux Workers en mode standalone ;
- **MinIO** : stockage objet compatible S3 qui héberge les couches Bronze, Silver et Gold.

Le flux de données est le suivant :

```
producer.py → Kafka (topic trips) → Spark Structured Streaming → MinIO (Bronze → Silver → Gold)
```

Organisation attendue du bucket :

```
lake/
├── bronze/trips_raw/        (JSON bruts, tels que lus dans Kafka)
├── silver/trips_clean/      (Parquet nettoyé et enrichi)
├── gold/kpi_city_10min/     (Delta Lake : indicateurs agrégés)
└── checkpoints/             (checkpoints Structured Streaming)
```

### 2.3 Environnement technique

L'environnement est déployé avec Docker Compose (fichier `docker-compose.yml` à rédiger par le binôme) : Kafka (mode KRaft), Spark Master, deux Spark Workers, MinIO et un notebook Jupyter avec PySpark. Le code est écrit en PySpark ; Scala est accepté.

---

## 3 Travail demandé

### 3.1 Partie 1 : Mise en place du cluster et positionnement

#### 3.1.1 Objectif

Déployer l'environnement et justifier le choix de Spark.

#### 3.1.2 Mise en place technique

1. Déployer avec Docker Compose : Kafka, Spark Master + 2 Workers, MinIO, Jupyter.
2. Créer le bucket `lake` dans MinIO et le topic Kafka `trips` avec 3 partitions.
3. Lancer une `SparkSession` connectée au Master (`spark://spark-master:7077`) et afficher : la version de Spark, le master, l'appName et le nombre de cœurs disponibles (`sc.defaultParallelism`).
4. Dans le rapport (une page maximum) :
   - Expliquer le rôle du Driver, des Executors, du Cluster Manager et du SparkContext dans votre déploiement.
   - Citer deux limites de MapReduce/Hadoop que Spark corrige, en les reliant à ce projet.

#### 3.1.3 Résultat attendu

L'interface Spark Master (port 8080) affiche 2 Workers actifs ; la console MinIO affiche le bucket `lake`.

---

### 3.2 Partie 2 : Traitement batch avec SparkCore (RDD)

#### 3.2.1 Objectif

Manipuler l'API bas niveau sur un historique de trajets. Lancer `producer.py --mode file --n 50000` pour générer le fichier `trips_history.jsonl`, puis le copier dans `lake/bronze/history/`.

#### 3.2.2 Mise en place technique

1. Charger le fichier en RDD avec `sc.textFile()` et parser chaque ligne (`json.loads`).
2. Avec `filter`, garder uniquement les trajets terminés (`ENDED`).
3. Avec `map` + `reduceByKey`, calculer le chiffre d'affaires total par ville.
4. Calculer la durée moyenne d'un trajet par ville et par type de véhicule (somme et nombre en un seul passage, avec `reduceByKey` ou `aggregateByKey`).
5. Afficher le top 5 des stations de départ par nombre de trajets terminés (`takeOrdered` ou `sortBy` + `take`).
6. Afficher le lineage avec `toDebugString()` et indiquer quelles opérations sont des transformations (lazy) et lesquelles sont des actions.
7. Dans le rapport : capture du DAG dans Spark UI, nombre de stages, et explication du shuffle provoqué par `reduceByKey`. Expliquer comment le lineage permet la tolérance aux pannes.

#### 3.2.3 Résultat attendu

Tableau du chiffre d'affaires par ville et de la durée moyenne par ville et type de véhicule, top 5 des stations de départ, capture du DAG.

---

### 3.3 Partie 3 : Spark SQL et DataFrames

#### 3.3.1 Objectif

Refaire et enrichir l'analyse avec l'API structurée.

#### 3.3.2 Mise en place technique

1. Lire `trips_history.jsonl` et `stations.json` en DataFrames avec un schéma explicite (`StructType`), sans inférence.
2. Refaire le calcul de la Partie 2 (chiffre d'affaires par ville) avec l'API DataFrame, puis en SQL (`createOrReplaceTempView` + `spark.sql`).
3. Joindre les trajets terminés au référentiel stations (sur la station de départ) et calculer le nombre de trajets et le chiffre d'affaires par type de zone et par ville.
4. Écrire une UDF `trip_band(duration_s)` qui retourne `court` (< 10 minutes), `moyen` (10 à 30 minutes) ou `long` (> 30 minutes). Comparer ensuite avec une version sans UDF (`when`/`otherwise`) et expliquer pourquoi la seconde est plus performante.
5. Écrire le résultat nettoyé en Parquet dans `lake/silver/trips_history/`, partitionné par `city`.
6. Exécuter `explain(True)` sur la jointure et identifier dans le rapport : le plan logique, le plan optimisé par Catalyst et la stratégie de jointure physique (`BroadcastHashJoin` ou `SortMergeJoin`).
7. Dans le rapport : comparer RDD, DataFrame et Dataset (typage, optimisation Catalyst/Tungsten) en vous appuyant sur les temps d'exécution mesurés en Parties 2 et 3.

#### 3.3.3 Résultat attendu

Fichiers Parquet partitionnés visibles dans MinIO, sortie de `explain(True)` commentée.

---

### 3.4 Partie 4 : Structured Streaming depuis Kafka

#### 3.4.1 Objectif

Passer du batch au temps réel. Lancer `producer.py --mode kafka --rate 20` (20 événements par seconde).

#### 3.4.2 Mise en place technique

1. Lire le topic `trips` avec `spark.readStream.format("kafka")`.
2. Convertir la colonne `value` en colonnes typées avec `from_json` et le schéma de la Partie 3.
3. Afficher le flux brut dans un sink console (`outputMode("append")`).
4. Écrire en parallèle le flux brut (JSON) dans `lake/bronze/trips_raw/` avec un checkpoint dédié.
5. Calculer le nombre de trajets par ville et par statut, affiché en console en `outputMode("complete")`.
6. Ajouter un watermark de 10 minutes sur `event_time` et expliquer, avec un exemple tiré de vos logs, ce que devient un événement arrivant avec 15 minutes de retard.
7. Dans le rapport : expliquer le modèle source → transformation → sink (table infinie), la différence entre micro-batch (`trigger(processingTime=...)`) et traitement continu (`trigger(continuous=...)`) et les trois modes de sortie (`append`, `update`, `complete`).

#### 3.4.3 Résultat attendu

Captures du sink console avec plusieurs micro-batches successifs, fichiers JSON dans la couche Bronze.

---

### 3.5 Partie 5 : Pipeline de production Spark–Kafka

#### 3.5.1 Objectif

Produire des indicateurs fiables et durables.

#### 3.5.2 Mise en place technique

1. **Nettoyage et dédoublonnage** : supprimer les doublons avec `dropDuplicates(["trip_id", "status"])` combiné au watermark.
2. **Enrichissement** : joindre le flux au référentiel statique stations (jointure stream-static) pour ajouter le quartier et le type de zone de la station de départ, puis ajouter la colonne `trip_band`.
3. **Sink Silver** : écrire le flux enrichi en Parquet dans `lake/silver/trips_clean/`, partitionné par `city` et `date`.
4. **Fenêtrage** : calculer par ville :
   - fenêtre *tumbling* de 10 minutes : nombre de trajets terminés, chiffre d'affaires et durée moyenne ;
   - fenêtre *sliding* de 10 minutes glissant toutes les 5 minutes : taux de pannes (`FAULT_REPORTED` / total) et taux d'annulation (`CANCELLED` / total) ;
   - fenêtre *session* (`session_window`, inactivité de 5 minutes) par `user_id` : durée de la session et nombre de trajets enchaînés par session.
5. **Sink Gold** : écrire les KPI de la fenêtre tumbling en Delta Lake dans `lake/gold/kpi_city_10min/`, puis les relire en batch et afficher l'historique de la table (`DESCRIBE HISTORY`).
6. **Offsets et consumer groups** : arrêter la requête, laisser le producteur tourner 2 minutes, puis redémarrer. Montrer que le traitement reprend au bon offset grâce au checkpoint (contenu du dossier `checkpoints/.../offsets`). Comparer avec `kafka-consumer-groups.sh --describe`.
7. Dans le rapport : expliquer comment le pipeline garantit l'exactly-once (source rejouable, checkpoint, sink idempotent ou transactionnel) et pourquoi un sink console ne l'offre pas.

#### 3.5.3 Résultat attendu

Table Delta Gold consultable, preuve de reprise après arrêt sans perte ni doublon (comptage avant et après redémarrage).

---

### 3.6 Partie 6 : Analyse de graphes avec GraphX et GraphFrames

#### 3.6.1 Objectif

Construire et analyser le graphe orienté stations–trajets issu des trajets Pedali. Utiliser GraphFrames avec les DataFrames Spark et GraphX avec l'API Scala/RDD pour identifier les stations les plus centrales, explorer les motifs de déplacement et repérer les stations en déséquilibre qui doivent être rééquilibrées.

#### 3.6.2 Mise en place technique

1. **Préparer les données** : à partir de la couche Silver, générer le jeu de sommets stations (identifiant, ville, type de zone, capacité) et les arêtes `TRIP` (station de départ → station d'arrivée), agrégées par couple de stations avec le nombre de trajets, la durée moyenne et la distance moyenne. Ajouter un attribut `period` (matin, journee, soir) pour distinguer les flux pendulaires. Exclure les arêtes orphelines (extrémité absente des sommets) et traiter à part les boucles (départ = arrivée).
2. **GraphFrames (PySpark)** : charger les sommets et arêtes dans deux DataFrames (colonnes `id`, `src`, `dst`) et créer un `GraphFrame(vertices, edges)`. Contrôler les nombres de sommets et d'arêtes par ville, ainsi que l'absence d'arêtes orphelines.
3. **Motifs avec GraphFrames** : utiliser `find()` pour rechercher les allers-retours (`(a)-[e1]->(b); (b)-[e2]->(a)`), les boucles de trois stations (`(a)-[]->(b); (b)-[]->(c); (c)-[]->(a)`) et les corridors très fréquentés (filtre sur le nombre de trajets). Calculer les degrés (`inDegrees`, `outDegrees`) pondérés par le nombre de trajets et en déduire, pour chaque station et chaque période, le solde net (arrivées − départs) : stations « sources » qui se vident, stations « puits » qui saturent.
4. **GraphX (Scala)** : exporter les mêmes tables en Parquet, associer à chaque station un `VertexId` numérique unique (`Long`) et construire un `Graph(verticesRDD, edgesRDD)` avec `org.apache.spark.graphx`. Calculer `degrees`, `pageRank` (stations les plus centrales), `connectedComponents` (sous-réseaux isolés, par exemple par ville) et `ShortestPaths` vers deux stations de référence (gare principale de chaque ville).
5. **Comparer les analyses** : rapprocher, sur un même sous-graphe, les degrés et le PageRank obtenus par GraphX et GraphFrames ; commenter les différences d'API (RDD/Scala vs DataFrames/PySpark), de résultats et de temps d'exécution. Discuter ce que mesure la centralité dans un réseau de mobilité (attractivité, rôle de correspondance) et ses limites.
6. **Recommander un rééquilibrage** : définir des seuils explicites (solde net par période rapporté à la capacité de la station, PageRank, fréquence d'un corridor) et produire une liste motivée de stations à réapprovisionner ou à délester, avec les couples station source → station cible proposés pour les camions de rééquilibrage. Vérifier séparément que les scénarios injectés par `producer.py` (station qui se vide, boucle touristique, flux pendulaires) sont retrouvés.
7. **Restituer** : écrire les indicateurs et motifs en Parquet sous `lake/gold/graph_analysis/`, partitionnés par ville et par type de résultat. Fournir une représentation visuelle du réseau d'une ville (taille des sommets proportionnelle au PageRank, épaisseur des arêtes proportionnelle au nombre de trajets) et des métriques pouvant être affichées dans le tableau de bord d'exploitation.
8. Dans le rapport : fournir les schémas sommets/arêtes, les captures des deux analyses, les résultats obtenus et leurs limites. Documenter les versions compatibles de Spark, Scala et GraphFrames, l'ajout du package GraphFrames et le lancement du code GraphX en Scala.

#### 3.6.3 Résultat attendu

Deux analyses reproductibles sur un même graphe de trajets : motifs et soldes nets avec GraphFrames, métriques et algorithmes avec GraphX ; liste motivée des stations à rééquilibrer, comparaison commentée et exports Parquet accompagnés d'une visualisation.

---

## 4 Délivrable et date de rendu

Le projet est rendu en deux jalons. Tout retard entraîne une pénalité de **2 points par jour**.

- **Jalon 1** : Parties 1, 2 et 3 (batch), la date d'échéance est le **29/11/2026**.
- **Jalon 2** : Parties 4, 5 et 6 (streaming, GraphX et GraphFrames) + soutenance, la date d'échéance est le **20/12/2026**.

### 4.1 Éléments à rendre

1. **Dépôt Git** (GitHub ou GitLab) contenant le `docker-compose.yml`, les scripts ou notebooks PySpark des parties 1–5, le traitement GraphFrames en PySpark, le traitement GraphX en Scala, ainsi qu'un `README.md` de lancement (versions et dépendances incluses).
2. **Rapport PDF** (10 pages maximum) répondant aux questions théoriques et commentant les expérimentations des six parties.
3. **Captures et preuves obligatoires** :
   - Spark Master UI avec les deux Workers actifs ;
   - DAG et stages Spark UI (Parties 2 et 3) ;
   - sortie de `explain(True)` (Partie 3) ;
   - sink console avec plusieurs micro-batches (Partie 4) ;
   - `mc ls --recursive local/lake/` : couches Bronze, Silver et Gold ;
   - `DESCRIBE HISTORY` sur la table Delta Gold ;
   - `kafka-consumer-groups.sh --describe` (Partie 5) ;
   - Partie 6 : modèle du graphe, motif GraphFrames (aller-retour ou boucle de trois stations), résultat du PageRank GraphX, liste des stations à rééquilibrer, comparaison des degrés et exports Parquet.
4. **Soutenance de 10 minutes** : démonstration du pipeline streaming et de l'analyse de graphes, puis questions individuelles.
