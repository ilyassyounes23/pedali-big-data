# Partie 1 : Mise en place du cluster et positionnement architectural

## 1. Rôles des composants Spark dans le déploiement Pedali.ma

Dans notre architecture de calcul distribué pour le service de mobilité partagée Pedali.ma, les composants Spark interagissent selon le modèle maître/esclave standalone :

* **Le Driver (hébergé dans le conteneur `jupyter`) :**  
  C'est le processus maître de l'application utilisateur. Il exécute la fonction `main()`, instancie la `SparkSession` et le `SparkContext`, transforme le code déclaratif (opérations RDD / DataFrames) en un graphe acyclique dirigé de tâches (**DAG**), et coordonne l'ordonnancement de l'exécution avec le Cluster Manager. C'est également lui qui collecte les résultats finaux lors de l'appel d'actions bloquantes (ex. `collect()`, `take()`).

* **Le Cluster Manager (conteneur `spark-master`) :**  
  Dans notre déploiement en mode Standalone (`spark://spark-master:7077`), le Master joue le rôle de gestionnaire de ressources globales du cluster. Il enregistre les Workers disponibles (`spark-worker-1` et `spark-worker-2`), surveille leur état de santé par des *heartbeats*, et alloue les cœurs CPU (8 cœurs par Worker) et la mémoire (1 Go par Worker) aux applications soumises par le Driver.

* **Les Executors (déployés sur `spark-worker-1` et `spark-worker-2`) :**  
  Ce sont les processus JVM ouvriers lancés sur chaque nœud de calcul à la demande du Driver via le Master. Chaque Executor est responsable d'exécuter des tâches individuelles (*Tasks*) en parallèle sur des partitions de données et de conserver les données en cache mémoire (ou disque). Dans notre cluster, les calculs d'agrégation de trajets (chiffre d'affaires, durées moyennes) sont répartis et exécutés localement par ces Executors.

* **Le SparkContext (`sc`) :**  
  C'est le point d'entrée programmatique historique vers les fonctionnalités de bas niveau du cluster Spark. Il établit la communication réseau bas niveau avec le Master, configure les paramètres de l'application (comme `sc.defaultParallelism`), gère la création des RDD (`sc.textFile()`, `sc.parallelize()`) et coordonne la transmission des fermetures (*closures*) et variables distribuées (*broadcast*, *accumulateurs*) vers les Executors.

---

## 2. Deux limites majeures de MapReduce/Hadoop corrigées par Spark

L'écosystème Hadoop MapReduce historique présentait des verrous architecturaux sévères que Spark résout directement pour le projet Pedali.ma :

### Limite 1 : Persistance intermédiaire sur disque obligatoire (I/O Bottleneck)
* **Problème MapReduce :** Chaque job MapReduce écrit obligatoirement ses résultats intermédiaires et finaux sur disque (HDFS) entre chaque phase de *Map* et de *Reduce*. Dans un pipeline itératif ou multi-étapes (comme le nettoyage des trajets, la jointure avec les stations et le calcul de métriques par ville), cela génère une surcharge massive d'I/O disque et de sérialisation.
* **Correction par Spark :** Spark introduit le modèle **RDD / In-Memory Computing**. Les données sont conservées en mémoire RAM entre les étapes successives d'un pipeline (via le *lineage* sans écriture disque superflue). Pour Pedali.ma, les 50 000 trajets peuvent être filtrés, transformés et analysés en mémoire vive, divisant les temps de traitement par un facteur 10 à 100.

### Limite 2 : Absence de moteur unifié pour le Streaming et le Graphe
* **Problème MapReduce :** MapReduce est un moteur purement *batch* orienté fichiers statiques. Pour traiter des événements temps réel (les trajets Kafka des bornes Pedali) ou analyser des topologies de réseau (la connectivité des stations), une entreprise devait empiler des technologies hétérogènes distinctes (Apache Storm, Giraph, etc.), créant une complexité opérationnelle critique.
* **Correction par Spark :** Spark propose une **plateforme unifiée** reposant sur une abstraction commune. Le même cluster traite le batch (SparkCore, Spark SQL), le streaming temps réel (Structured Streaming depuis Kafka) et l'analyse de réseaux (GraphX et GraphFrames pour le rééquilibrage de stations à Marrakech ou Casablanca) sans changer d'infrastructure ni de paradigme de programmation.
