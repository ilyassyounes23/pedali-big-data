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

# GraphFrames 0.9.2 (Partie 6) - bindings PySpark. Le wheel graphframes-py
# exige Python >= 3.10 alors qu'apache/spark:3.5.0 embarque Python 3.8 :
# on extrait le package et on ajoute "from __future__ import annotations"
# pour supporter les annotations PEP 585 (list[...] / dict[...]).
RUN curl -fsSL -o /tmp/graphframes_py-0.9.2-py3-none-any.whl \
        https://files.pythonhosted.org/packages/c2/36/dfe9147d72073be8805fa75354aae5943ed3a6c739e06cf5af42311ae7a9/graphframes_py-0.9.2-py3-none-any.whl \
    && python3 -m zipfile -e /tmp/graphframes_py-0.9.2-py3-none-any.whl /tmp/gf \
    && sed -i '1i from __future__ import annotations' /tmp/gf/graphframes/graphframe.py /tmp/gf/graphframes/classic/graphframe.py \
    && cp -r /tmp/gf/graphframes /usr/local/lib/python3.8/dist-packages/ \
    && rm -rf /tmp/gf /tmp/graphframes_py-0.9.2-py3-none-any.whl

WORKDIR /workspace

EXPOSE 8888 4040

CMD ["jupyter", "lab", "--ip=0.0.0.0", "--port=8888", "--no-browser", "--allow-root", "--NotebookApp.token=''"]
