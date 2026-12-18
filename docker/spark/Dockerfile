FROM apache/spark:3.5.0

USER root

# Installation de curl pour télécharger les connecteurs S3A
RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Connecteurs Hadoop AWS S3A + AWS SDK pour l'accès à MinIO (s3a://lake/...)
RUN curl -fsSL -o /opt/spark/jars/hadoop-aws-3.3.4.jar \
        https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
    && curl -fsSL -o /opt/spark/jars/aws-java-sdk-bundle-1.12.262.jar \
        https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar

# Connecteur Spark Structured Streaming <-> Kafka (Partie 4)
# spark-sql-kafka dépend de spark-streaming-kafka-0-10 (KafkaConfigUpdater, etc.)
RUN curl -fsSL -o /opt/spark/jars/spark-streaming-kafka-0-10_2.12-3.5.0.jar \
        https://repo1.maven.org/maven2/org/apache/spark/spark-streaming-kafka-0-10_2.12/3.5.0/spark-streaming-kafka-0-10_2.12-3.5.0.jar \
    && curl -fsSL -o /opt/spark/jars/spark-sql-kafka-0-10_2.12-3.5.0.jar \
        https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.0/spark-sql-kafka-0-10_2.12-3.5.0.jar \
    && curl -fsSL -o /opt/spark/jars/kafka-clients-3.4.1.jar \
        https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
    && curl -fsSL -o /opt/spark/jars/spark-token-provider-kafka-0-10_2.12-3.5.0.jar \
        https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.0/spark-token-provider-kafka-0-10_2.12-3.5.0.jar \
    && curl -fsSL -o /opt/spark/jars/commons-pool2-2.11.1.jar \
        https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar

# Delta Lake 3.1.0 (Partie 5) - artefact io.delta:delta-spark_2.12 (delta-core
# n'existe plus après la 2.4) + delta-storage pour les sinks cloud (S3A/MinIO)
RUN curl -fsSL -o /opt/spark/jars/delta-spark_2.12-3.1.0.jar \
        https://repo1.maven.org/maven2/io/delta/delta-spark_2.12/3.1.0/delta-spark_2.12-3.1.0.jar \
    && curl -fsSL -o /opt/spark/jars/delta-storage-3.1.0.jar \
        https://repo1.maven.org/maven2/io/delta/delta-storage/3.1.0/delta-storage-3.1.0.jar

# GraphFrames 0.9.2 (Partie 6) - compatible Spark 3.5.x / Scala 2.12,
# utilise spark-graphx_2.12 déjà présent dans la distribution Spark
RUN curl -fsSL -o /opt/spark/jars/graphframes-spark3_2.12-0.9.2.jar \
        https://repo1.maven.org/maven2/io/graphframes/graphframes-spark3_2.12/0.9.2/graphframes-spark3_2.12-0.9.2.jar

USER spark
