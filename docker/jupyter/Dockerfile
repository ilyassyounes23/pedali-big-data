FROM spark_image:latest

USER root

# Configurer l'environnement Spark & Python
ENV SPARK_HOME=/opt/spark
ENV PATH=$PATH:$SPARK_HOME/bin:$SPARK_HOME/sbin
ENV PYSPARK_PYTHON=python3
ENV PYSPARK_DRIVER_PYTHON=python3

# Installation de pip et des dépendances Python requises pour Jupyter et le projet
RUN apt-get update && apt-get install -y --no-install-recommends \
    python3-pip \
    curl \
    && rm -rf /var/lib/apt/lists/*

RUN pip3 install --no-cache-dir \
    jupyterlab \
    notebook \
    pyspark==3.5.0 \
    findspark \
    delta-spark==3.1.0 \
    kafka-python \
    boto3 \
    pandas \
    matplotlib

WORKDIR /workspace

EXPOSE 8888 4040

CMD ["jupyter", "lab", "--ip=0.0.0.0", "--port=8888", "--no-browser", "--allow-root", "--NotebookApp.token=''"]
