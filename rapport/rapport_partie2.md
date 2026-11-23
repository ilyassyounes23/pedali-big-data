# Partie 2 : Traitement Batch avec SparkCore (RDD)

## 1. Méthode de génération des 50 000 événements
La simulation des trajets de mobilité partagée pour **Pedali.ma** a été exécutée avec la commande :
```bash
python scripts/producer.py --mode file --n 50000 --output data/trips_history.jsonl
```
* **Statistiques générées :** 51 017 lignes au total, dont 50 000 trajets uniques et **1 017 doublons injectés (~2,03 %)**.
* **Respect strict du cahier des charges :**
  * 4 villes couvertes : Casablanca, Rabat, Marrakech, Tanger.
  * 3 types de véhicules : `BIKE` (sans batterie), `EBIKE` et `SCOOTER` (avec batterie 10-100 %).
  * 5 statuts : `ENDED` (35 533 trajets), `RESERVED`, `UNLOCKED`, `CANCELLED`, `FAULT_REPORTED`.
  * Règle d'intégrité des valeurs nulles : les champs `end_station`, `duration_s`, `distance_km` et `price_mad` ne sont renseignés que pour le statut `ENDED` (`null` sinon).
  * 5 % d'événements en retard simulés (jusqu'à 15 min).
  * Scénarios injectés perceptibles : station qui se vide à Casablanca (`S-CAS-001`), boucle touristique à Marrakech (`S-MAR-002`, `003`, `004`), flux pendulaires et véhicule à pannes répétées.
* **Transfert MinIO (Data Lake Bronze) :**
  Le fichier a été copié dans le stockage S3 à l'emplacement exact requis :  
  `lake/bronze/history/trips_history.jsonl` (Taille : 15,34 MiB).

---

## 2. Pipeline de traitement SparkCore (RDD)

Le traitement s'appuie exclusivement sur les primitives de bas niveau de SparkCore connectées au cluster Standalone (`spark://spark-master:7077`).

### A. Chargement et filtrage
* **Chargement distribué (`sc.textFile`) :** Lecture du fichier depuis MinIO via le protocole S3A et parsing JSON avec `json.loads` :
  ```python
  rdd_raw = sc.textFile("s3a://lake/bronze/history/trips_history.jsonl")
  rdd_trips = rdd_raw.map(lambda line: json.loads(line))
  ```
* **Filtrage des trajets terminés (`filter`) :**
  ```python
  rdd_ended = rdd_trips.filter(lambda t: t.get("status") == "ENDED").cache()
  ```
  Sur les 51 017 événements, exactement **35 533 trajets ENDED** sont retenus et persistés en cache mémoire (`rdd_ended.cache()`).

---

### B. Chiffre d'affaires par ville (`map` + `reduceByKey`)
Chaque enregistrement est transformé en paire `(ville, prix)`, puis les montants sont agrégés par ville :
```python
rdd_ca = rdd_ended.map(lambda t: (t["city"], t["price_mad"])).reduceByKey(lambda a, b: round(a + b, 2))
```

| Ville | Chiffre d'Affaires Total (MAD) |
| :--- | :---: |
| **Casablanca** | 405 101,91 MAD |
| **Marrakech** | 414 312,14 MAD |
| **Rabat** | 402 426,86 MAD |
| **Tanger** | 415 172,14 MAD |
| **TOTAL NATIONAL** | **1 637 013,05 MAD** |

*Temps d'exécution mesuré :* **1,18 s**.

---

### C. Durée moyenne par ville et par type de véhicule (En 1 seule passe)
Pour éviter de parcourir les données deux fois, l'agrégation calcule simultanément la somme des durées et l'effectif dans un tuple accumulateur `(somme_durees, compte)`, puis dérive la moyenne :
```python
rdd_duration = rdd_ended \
    .map(lambda t: ((t["city"], t["vehicle_type"]), (t["duration_s"], 1))) \
    .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1])) \
    .mapValues(lambda s: (round(s[0] / s[1], 2), round(s[0] / s[1] / 60.0, 2), s[1]))
```

| Ville | Type de Véhicule | Durée Moyenne (s) | Durée Moyenne (min) | Nombre de Trajets |
| :--- | :--- | :---: | :---: | :---: |
| **Casablanca** | BIKE | 2 165,24 s | 36,09 min | 2 919 |
| **Casablanca** | EBIKE | 2 194,52 s | 36,58 min | 3 032 |
| **Casablanca** | SCOOTER | 2 215,83 s | 36,93 min | 2 841 |
| **Marrakech** | BIKE | 2 188,70 s | 36,48 min | 3 021 |
| **Marrakech** | EBIKE | 2 233,79 s | 37,23 min | 2 981 |
| **Marrakech** | SCOOTER | 2 174,69 s | 36,24 min | 2 978 |
| **Rabat** | BIKE | 2 196,10 s | 36,60 min | 3 000 |
| **Rabat** | EBIKE | 2 177,82 s | 36,30 min | 2 888 |
| **Rabat** | SCOOTER | 2 184,60 s | 36,41 min | 2 897 |
| **Tanger** | BIKE | 2 157,73 s | 35,96 min | 2 963 |
| **Tanger** | EBIKE | 2 212,62 s | 36,88 min | 3 032 |
| **Tanger** | SCOOTER | 2 208,49 s | 36,81 min | 2 981 |

*Temps d'exécution mesuré :* **0,86 s**.

---

### D. Top 5 des stations de départ les plus fréquentées
Calculé avec `map`, `reduceByKey` et `takeOrdered` avec un tri secondaire déterministe sur l'identifiant :
```python
rdd_stations = rdd_ended.map(lambda t: (t["start_station"], 1)).reduceByKey(lambda a, b: a + b)
top5 = rdd_stations.takeOrdered(5, key=lambda x: (-x[1], x[0]))
```

| Rang | Station de Départ | Nombre de Départs | Analyse métier |
| :---: | :--- | :---: | :--- |
| **1** | `S-CAS-001` (Casablanca) | **1 136** | **Station source en déséquilibre** (se vide en continu) |
| **2** | `S-MAR-003` (Marrakech) | **446** | Station de la **boucle touristique** $A \rightarrow B \rightarrow C \rightarrow A$ |
| **3** | `S-MAR-004` (Marrakech) | **436** | Station de la **boucle touristique** |
| **4** | `S-MAR-002` (Marrakech) | **400** | Station de la **boucle touristique** |
| **5** | `S-MAR-098` (Marrakech) | **144** | Station résidentielle périphérique |

*Temps d'exécution mesuré :* **0,64 s**.

---

## 3. Analyse du Lineage, DAG et Shuffle Spark UI

### A. Sortie réelle de `toDebugString()` (Lineage)
```text
(2) PythonRDD[9] at collect
 |  MapPartitionsRDD[8] at mapPartitions
 |  ShuffledRDD[7] at partitionBy
 +-(2) PairwiseRDD[6] at reduceByKey
    |  PythonRDD[5] at reduceByKey
    |  PythonRDD[3] at RDD (CachedPartitions: 2; MemorySize: 2.5 MiB)
    |  s3a://lake/bronze/history/trips_history.jsonl MapPartitionsRDD[1] at textFile
    |  s3a://lake/bronze/history/trips_history.jsonl HadoopRDD[0] at textFile
```

### B. Distinction Transformations (Lazy) vs Actions
* **Transformations (Paresseuses / Lazy) :** `textFile()`, `map()`, `filter()`, `reduceByKey()`, `mapValues()`.  
  *Principe :* Elles ne déclenchent aucun calcul immédiat. Elles se contentent d'enregistrer la recette dans le graphe de dépendance (**DAG**). Spark attend qu'une action soit requise pour optimiser le plan.
* **Actions :** `count()`, `collect()`, `takeOrdered()`.  
  *Principe :* Elles forcent l'évaluation du DAG, divisent le calcul en *Stages* et *Tasks*, et renvoient un résultat concret au Driver ou écrivent sur le stockage.

### C. Nombre de Stages et mécanisme de Shuffle de `reduceByKey`
* **Nombre de Stages :** Chaque calcul avec `reduceByKey` se décompose en **2 Stages réels** dans Spark UI :
  * **Stage 1 (Map Stage) :** Lecture des données, parsing JSON, filtrage et pré-agrégation locale (*map-side combine*) dans chaque partition.
  * **Stage 2 (Reduce Stage) :** Lecture des données mélangées via le réseau et réduction finale par clé.
* **Explication du Shuffle :**  
  `reduceByKey` induit une dépendance large (*Wide Dependency*). Comme les enregistrements d'une même ville (ou même station) sont initialement éparpillés sur différentes partitions des deux Workers, Spark doit redistribuer les données à travers le réseau en fonction du hachage de la clé (`partitionBy`). C'est l'étape de **Shuffle**.  
  *Optimisation clé de `reduceByKey` face à `groupByKey` :* `reduceByKey` effectue une réduction locale avant le transfert réseau (*Combiner*), ce qui minimise drastiquement les octets transférés lors du shuffle.

### D. Tolérance aux pannes par le Lineage
Contrairement aux bases de données traditionnelles qui répliquent les données sur disque pour résister aux pannes, Spark s'appuie sur le **Lineage** :
* Si un Worker subit une panne et perd une partition de données en mémoire, Spark ne recalcule pas tout le dataset.
* Grâce au graphe de dépendances acyclique conservé par le Driver, Spark identifie exactement les transformations parentes nécessaires pour **reconstruire uniquement la partition perdue** à partir de la source MinIO ou de la dernière partition de shuffle persistée.

---

## 4. Synthèse des temps d'exécution (Benchmark RDD)

| Traitement RDD | Action chronométrée | Temps d'exécution |
| :--- | :--- | :---: |
| **Chargement et Parsing JSON** | `rdd_trips.count()` | 6,89 s |
| **Filtrage ENDED et mise en cache** | `rdd_ended.count()` | 3,66 s |
| **Chiffre d'Affaires par ville** | `rdd_ca.collect()` | 1,18 s |
| **Durées moyennes par ville/véhicule** | `rdd_duration.collect()` | 0,86 s |
| **Top 5 stations de départ** | `rdd_stations.takeOrdered(5)` | 0,64 s |

*(Ces mesures serviront de base de comparaison directe pour évaluer le gain de performance apporté par l'optimiseur Catalyst en Partie 3).*
