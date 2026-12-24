#!/usr/bin/env python3
"""
Pedali.ma - Script de Vérification Globale du Pipeline (Parties 1, 2, 3)
Permet à tout évaluateur ou collaborateur (notamment Rim) de valider
l'état complet du cluster et des données en une seule commande.

Usage:
  python scripts/verify_pipeline.py
"""

import sys
import json
import urllib.request
import subprocess
import time

GREEN = "\033[92m"
RED = "\033[91m"
YELLOW = "\033[93m"
BLUE = "\033[94m"
RESET = "\033[0m"

def log_info(msg):
    print(f"{BLUE}[INFO]{RESET} {msg}")

def log_success(msg):
    print(f"{GREEN}[SUCCÈS]{RESET} {msg}")

def log_warn(msg):
    print(f"{YELLOW}[AVERTISSEMENT]{RESET} {msg}")

def log_error(msg):
    print(f"{RED}[ERREUR]{RESET} {msg}")

def check_docker_containers():
    log_info("Vérification des conteneurs Docker Compose...")
    required_services = ["kafka", "spark-master", "spark-worker-1", "spark-worker-2", "minio", "jupyter"]
    res = subprocess.run(["docker", "compose", "ps", "--format", "json"], capture_output=True, text=True)
    if res.returncode != 0:
        log_error("Docker Compose n'est pas accessible. Assurez-vous que Docker Desktop est lancé.")
        return False

    running_services = set()
    for line in res.stdout.strip().splitlines():
        if not line:
            continue
        try:
            info = json.loads(line)
            srv = info.get("Service") or info.get("Name", "")
            state = info.get("State", "")
            if state.lower() == "running":
                running_services.add(srv)
        except json.JSONDecodeError:
            pass

    missing = [s for s in required_services if s not in running_services]
    if missing:
        log_error(f"Services arrêtés ou absents : {', '.join(missing)}")
        return False
    log_success("Tous les services requis sont en cours d'exécution.")
    return True

def check_spark_master():
    log_info("Vérification du Master Spark et des Workers...")
    try:
        req = urllib.request.urlopen("http://localhost:8080/json/", timeout=5)
        data = json.loads(req.read().decode())
        status = data.get("status")
        workers = data.get("workers", [])
        alive_workers = [w for w in workers if w.get("state") == "ALIVE"]
        
        if status == "ALIVE" and len(alive_workers) >= 2:
            log_success(f"Spark Master ALIVE avec {len(alive_workers)} Workers ALIVE (Total cœurs: {data.get('cores')}).")
            return True
        else:
            log_warn(f"Spark Master status: {status}, Workers ALIVE: {len(alive_workers)}/2")
            return False
    except Exception as e:
        log_error(f"Impossible de joindre l'interface Web du Spark Master (http://localhost:8080) : {e}")
        return False

def check_kafka_topic():
    log_info("Vérification du topic Kafka 'trips' (3 partitions requises)...")
    try:
        res = subprocess.run(
            ["docker", "exec", "kafka", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "localhost:9092", "--describe", "--topic", "trips"],
            capture_output=True, text=True, timeout=10
        )
        if "PartitionCount: 3" in res.stdout:
            log_success("Topic Kafka 'trips' validé avec exactement 3 partitions.")
            return True
        else:
            log_warn(f"Topic Kafka présent mais configuration inattendue : {res.stdout.strip()}")
            return False
    except Exception as e:
        log_error(f"Erreur lors de la vérification Kafka : {e}")
        return False

def check_minio_lake():
    log_info("Vérification du Data Lake MinIO (bucket 'lake')...")
    try:
        res = subprocess.run(
            ["docker", "exec", "minio", "ls", "/data/lake"],
            capture_output=True, text=True, timeout=5
        )
        if res.returncode == 0:
            log_success("Bucket MinIO 'lake' accessible.")
            # Vérification des sous-dossiers bronze et silver
            res_bronze = subprocess.run(["docker", "exec", "minio", "ls", "/data/lake/bronze"], capture_output=True, text=True)
            res_silver = subprocess.run(["docker", "exec", "minio", "ls", "/data/lake/silver"], capture_output=True, text=True)
            if res_bronze.returncode != 0 or res_silver.returncode != 0:
                log_error("Dossier bronze ou silver absent du bucket 'lake'.")
                return False
            log_success("Dossiers bronze et silver confirmés dans MinIO.")
            return True
        else:
            log_error(f"Bucket 'lake' introuvable dans MinIO : {res.stderr}")
            return False
    except Exception as e:
        log_error(f"Erreur d'accès à MinIO : {e}")
        return False

def check_local_dataset():
    log_info("Vérification des jeux de données locaux...")
    import os
    stations_ok = os.path.exists("data/stations.json")
    trips_ok = os.path.exists("data/trips_history.jsonl")
    if stations_ok and trips_ok:
        stations_size = os.path.getsize("data/stations.json") / 1024
        trips_size = os.path.getsize("data/trips_history.jsonl") / (1024 * 1024)
        log_success(f"data/stations.json ({stations_size:.1f} Ko) et data/trips_history.jsonl ({trips_size:.1f} Mo) présents.")
        return True
    else:
        log_error(f"Fichiers manquants : stations={stations_ok}, trips={trips_ok}")
        return False

def main():
    print("=" * 70)
    print(" PEDALI.MA - AUDIT ET VÉRIFICATION DE CONFORMITÉ DES PARTIES 1, 2 ET 3")
    print("=" * 70)

    steps = [
        ("Conteneurs Docker", check_docker_containers),
        ("Données Locales", check_local_dataset),
        ("Spark Master & Workers", check_spark_master),
        ("Kafka KRaft Topic", check_kafka_topic),
        ("MinIO Data Lake", check_minio_lake),
    ]

    results = []
    for name, func in steps:
        print()
        ok = func()
        results.append((name, ok))

    print("\n" + "=" * 70)
    print(" RÉSUMÉ DE L'AUDIT DU PIPELINE PEDALI.MA")
    print("=" * 70)
    all_ok = True
    for name, ok in results:
        status_str = f"{GREEN}CONFORME{RESET}" if ok else f"{RED}NON CONFORME{RESET}"
        print(f"  * {name:30} : {status_str}")
        if not ok:
            all_ok = False

    print("=" * 70)
    if all_ok:
        print(f"{GREEN}[TOUS LES CONTRÔLES SONT VALIDÉS]{RESET} Le cluster et les données sont 100% opérationnels.")
        print("Pour relancer les batchs RDD et Spark SQL :")
        print("  docker exec jupyter python3 scripts/partie2_batch_rdd.py")
        print("  docker exec jupyter python3 scripts/partie3_spark_sql.py")
        sys.exit(0)
    else:
        print(f"{RED}[CERTAINS TESTS ONT ÉCHOUÉ]{RESET} Veuillez vérifier les services ci-dessus.")
        sys.exit(1)

if __name__ == "__main__":
    main()
