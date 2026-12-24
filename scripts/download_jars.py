#!/usr/bin/env python3
"""
Téléchargement des connecteurs Hadoop-AWS / S3A pour Spark (si exécution hors Docker).
Note : Les conteneurs Docker (spark-master, workers, jupyter) intègrent déjà ces JARs.
"""

import os
import urllib.request

JARS = [
    {
        "name": "hadoop-aws-3.3.4.jar",
        "url": "https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar",
        "size_expected_mb": 0.9
    },
    {
        "name": "aws-java-sdk-bundle-1.12.262.jar",
        "url": "https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar",
        "size_expected_mb": 267.6
    },
    {
        "name": "wildfly-openssl-1.0.7.Final.jar",
        "url": "https://repo1.maven.org/maven2/org/wildfly/openssl/wildfly-openssl/1.0.7.Final/wildfly-openssl-1.0.7.Final.jar",
        "size_expected_mb": 0.4
    }
]

def main():
    target_dir = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "jars")
    os.makedirs(target_dir, exist_ok=True)
    print(f"Dossier cible des JARs : {target_dir}")

    for item in JARS:
        path = os.path.join(target_dir, item["name"])
        if os.path.exists(path):
            size_mb = os.path.getsize(path) / (1024 * 1024)
            print(f"[OK] {item['name']} déjà présent ({size_mb:.1f} Mo).")
        else:
            print(f"[TÉLÉCHARGEMENT] {item['name']} depuis Maven Central...")
            urllib.request.urlretrieve(item["url"], path + ".part")
            os.replace(path + ".part", path)  # pas de JAR tronqué pris pour valide
            size_mb = os.path.getsize(path) / (1024 * 1024)
            print(f"[SUCCÈS] {item['name']} téléchargé ({size_mb:.1f} Mo).")

if __name__ == "__main__":
    main()
