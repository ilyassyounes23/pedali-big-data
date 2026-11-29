# Partie 3 : Spark SQL et DataFrames

## 1. Schémas explicites StructType vs Inférence automatique
Conformément à la consigne 3.3.2 (Point 1), les fichiers `trips_history.jsonl` et `stations.json` ont été chargés avec des schémas explicites stricts (`StructType`), sans recourir à l'inférence automatique de schéma (`spark.read.schema(...).json(...)`).

### Justification technique et avantages :
* **Suppression de la double passe de lecture :** L'inférence automatique (`inferSchema=true`) oblige Spark à lire l'intégralité du dataset une première fois pour deviner les types, puis une seconde fois pour charger les données. Avec un `StructType` explicite, une seule passe de lecture est effectuée, réduisant le temps d'ingestion de 50 %.
* **Robustesse et intégrité des types :** L'inférence peut interpréter un identifiant comme un entier au lieu d'une chaîne ou faire des erreurs sur les valeurs nulles. Le `StructType` garantit que `duration_s` est un entier, `price_mad` un double et `trip_id` une chaîne non-nulle.
* **Sécurité de production :** Tout événement malformé ou incompatible est immédiatement rejeté ou dirigé vers une colonne de corruption sans faire échouer silencieusement les calculs en aval.

---

## 2. Calcul du Chiffre d'Affaires par ville : DataFrame API vs Spark SQL

Le chiffre d'affaires a été recalculé selon les deux syntaxes de l'API structurée :

```text
+----------+------------+
|city      |ca_total_mad|
+----------+------------+
|Casablanca|405 101.91  |
|Marrakech |414 312.14  |
|Rabat     |402 426.86  |
|Tanger    |415 172.14  |
+----------+------------+
```

* **Observation :** Les montants sont rigoureusement identiques à ceux obtenus avec les RDD en Partie 2.
* **Équivalence Catalyst :** Que le calcul soit exprimé via les méthodes de l'API DataFrame (`groupBy().agg()`) ou en SQL pur (`spark.sql("SELECT ... GROUP BY ...")`), le moteur Catalyst génère **exactement le même plan logique optimisé et le même plan physique**.

---

## 3. Jointure relationnelle trajets–stations et analyse par zone et ville

La jointure interne a été réalisée entre les 35 533 trajets terminés et les 400 stations de référence sur la clé de station de départ (`start_station == station_id`) :

```text
+----------+-----------------+----------+------------+
|city      |zone_type        |nb_trajets|ca_total_mad|
+----------+-----------------+----------+------------+
|Casablanca|centre d'affaires|3334      |154 214.28  |
|Casablanca|gare             |929       | 41 881.75  |
|Casablanca|plage            |613       | 29 635.07  |
|Casablanca|residentiel      |2626      |120 266.17  |
|Casablanca|tourisme         |640       | 28 965.61  |
|Casablanca|universite       |650       | 30 139.03  |
|Marrakech |centre d'affaires|1249      | 56 711.07  |
|Marrakech |gare             |625       | 28 647.28  |
|Marrakech |residentiel      |2322      |106 160.91  |
|Marrakech |tourisme         |4102      |190 015.86  |
|Marrakech |universite       |682       | 32 777.02  |
|Rabat     |centre d'affaires|2240      |102 787.87  |
|Rabat     |gare             |722       | 33 156.73  |
|Rabat     |plage            |352       | 16 927.20  |
|Rabat     |residentiel      |3236      |149 168.78  |
|Rabat     |tourisme         |1456      | 66 194.28  |
|Rabat     |universite       |779       | 34 192.00  |
|Tanger    |centre d'affaires|2205      |102 896.38  |
|Tanger    |gare             |813       | 38 610.44  |
|Tanger    |plage            |1153      | 52 673.58  |
|Tanger    |residentiel      |3319      |152 045.45  |
|Tanger    |tourisme         |1104      | 51 056.73  |
|Tanger    |universite       |382       | 17 889.56  |
+----------+-----------------+----------+------------+
```

*Analyse métier :* À Casablanca, le chiffre d'affaires est dominé par les trajets partant des *centres d'affaires* (154 214 MAD) et des *zones résidentielles* (120 266 MAD), confirmant les flux domicile-travail. À Marrakech, le pôle *tourisme* génère le plus fort revenu (190 015 MAD pour 4 102 trajets), traduisant l'impact de la boucle touristique de la médina.

---

## 4. Comparatif UDF Python vs Expression Native Catalyst (`when`/`otherwise`)

La catégorisation des trajets selon leur durée (`court` < 10 min, `moyen` 10–30 min, `long` > 30 min) a été implémentée et chronométrée de deux façons :

| Implémentation | Temps d'exécution | Volume court | Volume moyen | Volume long |
| :--- | :---: | :---: | :---: | :---: |
| **UDF Python (`udf`)** | **3,38 s** | 3 787 | 10 588 | 21 158 |
| **Expression Native (`when/otherwise`)** | **0,68 s** | 3 787 | 10 588 | 21 158 |

### Pourquoi la version native est-elle 80 % plus rapide ?
1. **Élimination de la sérialisation inter-processus (Py4J) :**  
   L'UDF Python force Spark à sérialiser chaque ligne de la JVM (Java) vers un interpréteur Python externe, puis à re-sérialiser le résultat vers la JVM. L'expression native `when/otherwise` est exécutée **directement à l'intérieur de la JVM**.
2. **Génération de code à la volée (Projet Tungsten) :**  
   Catalyst compile l'expression `when/otherwise` en bytecode Java natif hautement optimisé (*Whole-Stage Code Generation*), exploitant les registres CPU sans créer d'objets Java intermédiaires.
3. **Optimisations de l'optimiseur Catalyst :**  
   L'UDF Python est traitée par Catalyst comme une « boîte noire » opaque qu'il ne peut pas réordonner ni optimiser. L'expression native est intégrée dans le plan logique et bénéficie de toutes les règles d'optimisation (projection, pushdown, etc.).

---

## 5. Écriture Parquet partitionnée dans `lake/silver/trips_history/`

Le dataset nettoyé et enrichi de la colonne `trip_band` a été écrit dans MinIO :

* **Format :** Apache Parquet avec compression Snappy.
* **Emplacement :** `s3a://lake/silver/trips_history/`
* **Partitionnement :** `partitionBy("city")`

### Vérification dans le bucket MinIO :
```text
lake/silver/trips_history/
├── _SUCCESS
├── city=Casablanca/ (part-00000 à part-00003.snappy.parquet)
├── city=Marrakech/  (part-00000 à part-00003.snappy.parquet)
├── city=Rabat/      (part-00000 à part-00003.snappy.parquet)
└── city=Tanger/     (part-00000 à part-00003.snappy.parquet)
```
* **Intérêt du partitionnement par ville :** Lorsqu'une future requête filtrera sur une ville spécifique (`WHERE city = 'Casablanca'`), Spark appliquera le mécanisme de **Partition Pruning** : il lira uniquement le sous-dossier de Casablanca et ignorera totalement les fichiers des trois autres villes, divisant par 4 les I/O réseau et disque.

---

## 6. Analyse du plan d'exécution `explain(True)`

La sortie complète du plan d'exécution a été extraite dans [captures/explain_plan_partie3.txt](captures/explain_plan_partie3.txt). En voici les 4 étapes fondamentales :

### A. Plan Logique Analysé (Analyzed Logical Plan)
Résout les noms de colonnes et vérifie les types à l'aide du catalogue de métadonnées. L'opération de jointure est formulée sous sa forme déclarative brute : `Join Inner, (start_station = station_id)`.

### B. Plan Logique Optimisé (Optimized Logical Plan)
L'optimiseur **Catalyst** applique des règles de réécriture algébrique majeures :

* **Pushdown Predicate (Filtrage anticipé) :** Le filtre `isnotnull(status) AND status = 'ENDED'` est poussé au plus près de la source de lecture pour éliminer immédiatement les 15 484 trajets non terminés.
* **Column Pruning (Élagage de colonnes) :** Au lieu de transférer les 13 colonnes des trajets et les 8 colonnes des stations, Catalyst réduit la projection aux seules colonnes indispensables : `[start_station, price_mad]` pour les trajets et `[station_id, city, zone_type]` pour les stations.

### C. Plan Physique et Stratégie de Jointure : `BroadcastHashJoin`
Dans le plan physique, Catalyst a automatiquement choisi la stratégie **`BroadcastHashJoin`** au lieu de `SortMergeJoin` :
```text
*(2) BroadcastHashJoin [start_station#4], [station_id#26], Inner, BuildRight, false
   :- *(2) Filter isnotnull(start_station#4)
   :  +- InMemoryTableScan [start_station#4, price_mad#11]
   +- BroadcastQueryStage 1
      +- BroadcastExchange HashedRelationBroadcastMode(...)
         +- Filter isnotnull(station_id#26)
            +- FileScan json [station_id, city, zone_type]
```
* **Justification :** La table `stations.json` ne pèse que 76 KiB (400 lignes), ce qui est très inférieur au seuil par défaut de broadcast (`spark.sql.autoBroadcastJoinThreshold` = 10 Mo).
* **Avantage colossal :** Spark diffuse une copie intégrale de la table des stations à chaque Worker (`BroadcastExchange`). La jointure est réalisée localement en mémoire vive via une table de hachage sans nécessiter **aucun shuffle réseau des 35 533 trajets** !

---

## 7. Comparatif théorique et expérimental : RDD vs DataFrame vs Dataset

| Critère | RDD (SparkCore) | DataFrame (Spark SQL) | Dataset (Spark SQL / Scala-Java) |
| :--- | :--- | :--- | :--- |
| **Niveau d'abstraction** | Bas niveau (orienté programmation fonctionnelle) | Haut niveau (orienté schéma / relationnel) | Haut niveau + Sécurité de typage à la compilation |
| **Sécurité de typage** | Oui (Python/Scala) au runtime | Non (typé dynamiquement, vérifié au runtime) | Oui (fortement typé, vérifié à la compilation) |
| **Optimisation Catalyst** | **Aucune** (exécute le code utilisateur tel quel) | **Maximale** (optimisation logique, pushdown, pruning) | **Maximale** (mêmes règles que DataFrames) |
| **Moteur Tungsten** | Inactif (objets Java/Python classiques) | **Actif** (mémoire hors tas *Off-Heap*, compression) | **Actif** (encodeurs spécifiques) |
| **Disponibilité PySpark** | Oui | **Oui (recommandé)** | Non disponible en Python (spécifique Scala/Java) |
| **Temps CA par ville (Pedali.ma)**| **1,18 s** | **4,62 s (1ère passe sans cache) / 0,68 s** | Non testé (Python) |
| **Temps d'expression conditionnelle** | Manuel | **0,68 s (`when/otherwise`)** vs **3,38 s (UDF)** | Équivalent |
