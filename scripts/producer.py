#!/usr/bin/env python3
"""
Simulateur d'événements de mobilité partagée - Pedali.ma
Projet Écosystème Big Data 2 - 5ème année EMSI

Ce script génère des événements de trajets réalistes respectant scrupuleusement
les spécifications du projet :
- 4 villes : Casablanca, Rabat, Marrakech, Tanger
- Types de véhicules : BIKE, EBIKE, SCOOTER
- Statuts d'événements : RESERVED, UNLOCKED, ENDED, CANCELLED, FAULT_REPORTED
- 5% d'événements en retard (jusqu'à 15 minutes)
- 2% de doublons (même trip_id et même status)
- Scénarios injectés :
    * Flux pendulaires (résidentiel -> centre d'affaires le matin, inverse le soir)
    * Station qui se vide en continu (première station de Casablanca : S-CAS-001)
    * Boucle touristique A -> B -> C -> A à Marrakech
    * Véhicule défaillant avec pannes répétées (V-SC-9999)

Modes :
- Mode fichier : python producer.py --mode file --n 50000 --output trips_history.jsonl
- Mode Kafka   : python producer.py --mode kafka --rate 20 --topic trips --bootstrap-servers localhost:9092
"""

import os
import sys
import json
import time
import random
import argparse
from datetime import datetime, timedelta, timezone

# Chargement du référentiel stations
STATIONS_PATH = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data", "stations.json")

def load_stations(filepath=STATIONS_PATH):
    if not os.path.exists(filepath):
        # Fallback si exécuté depuis un autre dossier
        alt_path = os.path.join("data", "stations.json")
        if os.path.exists(alt_path):
            filepath = alt_path
        else:
            raise FileNotFoundError(f"Fichier stations.json introuvable à {filepath}")
    
    stations = []
    with open(filepath, "r", encoding="utf-8") as f:
        for line in f:
            if line.strip():
                stations.append(json.loads(line.strip()))
    return stations

def build_producer():
    stations = load_stations()
    
    # Indexation des stations par ville et par type de zone
    stations_by_city = {}
    for s in stations:
        city = s["city"]
        stations_by_city.setdefault(city, []).append(s)
        
    cities = list(stations_by_city.keys())
    
    # Stations spécifiques pour les scénarios injectés
    marrakech_stations = stations_by_city.get("Marrakech", [])
    # Boucle touristique A -> B -> C -> A
    tourist_loop_stations = [s for s in marrakech_stations if s.get("zone_type") == "tourisme"][:3]
    if len(tourist_loop_stations) < 3:
        tourist_loop_stations = marrakech_stations[:3]
        
    # Station qui se vide en continu sans retour (à Casablanca)
    casa_stations = stations_by_city.get("Casablanca", [])
    draining_station = casa_stations[0]["station_id"] if casa_stations else "S-CAS-001"
    
    # Véhicule à pannes fréquentes
    faulty_vehicle_id = "V-SC-9999"
    
    return {
        "stations": stations,
        "stations_by_city": stations_by_city,
        "cities": cities,
        "tourist_loop": tourist_loop_stations,
        "draining_station": draining_station,
        "faulty_vehicle": faulty_vehicle_id
    }

def generate_trip_event(context, trip_counter, base_timestamp=None):
    """
    Génère un événement conforme aux spécifications du sujet.
    """
    if base_timestamp is None:
        base_timestamp = datetime.now(timezone.utc)
        
    # Choix aléatoire de la ville
    city = random.choice(context["cities"])
    city_stations = context["stations_by_city"][city]
    
    # Scénario 1 : Boucle touristique Marrakech (A -> B -> C -> A)
    is_tourist_loop = (city == "Marrakech" and random.random() < 0.12 and len(context["tourist_loop"]) == 3)
    
    # Scénario 2 : Flux pendulaires matin / soir
    hour = base_timestamp.hour
    is_morning_commute = (7 <= hour <= 9)
    is_evening_commute = (17 <= hour <= 19)
    
    residential = [s for s in city_stations if s.get("zone_type") == "residentiel"]
    business = [s for s in city_stations if s.get("zone_type") == "centre d'affaires"]
    
    if is_tourist_loop:
        step = random.choice([0, 1, 2])
        start_st = context["tourist_loop"][step]["station_id"]
        end_st = context["tourist_loop"][(step + 1) % 3]["station_id"]
    elif is_morning_commute and residential and business and random.random() < 0.65:
        start_st = random.choice(residential)["station_id"]
        end_st = random.choice(business)["station_id"]
    elif is_evening_commute and residential and business and random.random() < 0.65:
        start_st = random.choice(business)["station_id"]
        end_st = random.choice(residential)["station_id"]
    elif city == "Casablanca" and random.random() < 0.15:
        # Scénario station qui se vide : beaucoup de départs, très peu d'arrivées
        start_st = context["draining_station"]
        other_stations = [s["station_id"] for s in city_stations if s["station_id"] != context["draining_station"]]
        end_st = random.choice(other_stations)
    else:
        st_sample = random.sample(city_stations, 2) if len(city_stations) >= 2 else (city_stations[0], city_stations[0])
        start_st = st_sample[0]["station_id"]
        end_st = st_sample[1]["station_id"]
        
    # Statut du trajet
    # Répartition réaliste : majorité ENDED pour l'analyse batch et graphe
    status_weights = [
        ("ENDED", 0.70),
        ("RESERVED", 0.10),
        ("UNLOCKED", 0.08),
        ("CANCELLED", 0.07),
        ("FAULT_REPORTED", 0.05)
    ]
    statuses, weights = zip(*status_weights)
    status = random.choices(statuses, weights=weights, k=1)[0]
    
    # Véhicule
    # Scénario 4 : Véhicule qui accumule les pannes
    if status == "FAULT_REPORTED" and random.random() < 0.35:
        vehicle_type = "SCOOTER"
        vehicle_id = context["faulty_vehicle"]
    else:
        vehicle_type = random.choice(["BIKE", "EBIKE", "SCOOTER"])
        prefix = "EB" if vehicle_type == "EBIKE" else ("SC" if vehicle_type == "SCOOTER" else "BK")
        vehicle_id = f"V-{prefix}-{random.randint(100, 999):04d}"
        
    user_id = f"U-{random.randint(10000, 99999)}"
    trip_id = f"T-{trip_counter:08d}"
    
    # Données conditionnelles au statut
    if status == "ENDED":
        duration_s = random.randint(180, 4200) # 3 min à 70 min
        distance_km = round(random.uniform(0.5, 14.5), 2)
        # Tarification : base 5 MAD + variable selon durée et type
        multiplier = 1.0 if vehicle_type == "BIKE" else (1.5 if vehicle_type == "EBIKE" else 2.0)
        price_mad = round(5.0 + (duration_s / 60.0) * 0.75 * multiplier, 2)
        end_station_val = end_st
    else:
        duration_s = None
        distance_km = None
        price_mad = None
        end_station_val = None
        
    # Batterie : null pour BIKE, 5-100% pour EBIKE et SCOOTER
    battery_pct = None if vehicle_type == "BIKE" else random.randint(10, 100)
    
    # Gestion des événements en retard (5% d'événements avec jusqu'à 15 minutes de retard)
    event_timestamp = base_timestamp
    if random.random() < 0.05:
        delay_seconds = random.randint(60, 900) # 1 à 15 minutes
        event_timestamp = base_timestamp - timedelta(seconds=delay_seconds)
        
    event = {
        "trip_id": trip_id,
        "user_id": user_id,
        "vehicle_id": vehicle_id,
        "vehicle_type": vehicle_type,
        "start_station": start_st,
        "end_station": end_station_val,
        "city": city,
        "status": status,
        "duration_s": duration_s,
        "distance_km": distance_km,
        "battery_pct": battery_pct,
        "price_mad": price_mad,
        "event_time": event_timestamp.strftime("%Y-%m-%dT%H:%M:%SZ")
    }
    
    return event

def run_file_mode(output_file, num_events):
    """
    Mode Batch : génère num_events dans un fichier JSONL.
    Injecte ~2% de doublons comme demandé.
    """
    print(f"[INFO] Initialisation du générateur en mode FILE...")
    context = build_producer()
    print(f"[INFO] {len(context['stations'])} stations chargées dans {len(context['cities'])} villes.")
    print(f"[INFO] Génération de {num_events} événements vers '{output_file}'...")
    
    os.makedirs(os.path.dirname(os.path.abspath(output_file)), exist_ok=True)
    
    # Base temporelle couvrant une semaine pour avoir des flux variés
    start_date = datetime(2026, 11, 15, 6, 0, 0, tzinfo=timezone.utc)
    
    generated_count = 0
    duplicate_count = 0
    buffer = []
    
    with open(output_file, "w", encoding="utf-8") as f:
        for i in range(1, num_events + 1):
            # Incrémentation du temps pour simuler la chronologie des événements
            current_time = start_date + timedelta(seconds=i * 12)
            event = generate_trip_event(context, i, current_time)
            
            f.write(json.dumps(event, ensure_ascii=False) + "\n")
            generated_count += 1
            
            # Injection de 2% de doublons (même trip_id et même status)
            if random.random() < 0.02:
                duplicate_event = dict(event)
                buffer.append(duplicate_event)
                duplicate_count += 1
                
            # Écriture périodique des doublons stockés
            if len(buffer) >= 20:
                for dup in buffer:
                    f.write(json.dumps(dup, ensure_ascii=False) + "\n")
                    generated_count += 1
                buffer.clear()
                
            if i % 10000 == 0 or i == num_events:
                print(f"  -> {i}/{num_events} événements traités...")
                
        # Vider les éventuels doublons restants
        for dup in buffer:
            f.write(json.dumps(dup, ensure_ascii=False) + "\n")
            generated_count += 1
            
    print(f"[SUCCÈS] Génération terminée !")
    print(f"  * Total lignes écrites : {generated_count}")
    print(f"  * Trajets uniques      : {num_events}")
    print(f"  * Doublons injectés    : {duplicate_count} (~{round(duplicate_count/num_events*100, 2)}%)")
    print(f"  * Fichier de sortie    : {output_file}")

def run_kafka_mode(topic, bootstrap_servers, rate):
    """
    Mode Streaming : publie continuellement dans le topic Kafka à 'rate' événements/seconde.
    """
    try:
        from kafka import KafkaProducer
    except ImportError:
        print("[ERREUR] Le package 'kafka-python' est requis pour le mode streaming.")
        print("Installez-le avec : pip install kafka-python")
        sys.exit(1)
        
    print(f"[INFO] Connexion au cluster Kafka : {bootstrap_servers}")
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers.split(","),
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )
    context = build_producer()
    print(f"[INFO] Début de la publication sur le topic '{topic}' à {rate} msg/s (Ctrl+C pour arrêter)...")
    
    # Identifiants uniques d'un lancement à l'autre : sinon, après un redémarrage,
    # les nouveaux trajets seraient pris pour des doublons.
    trip_id_counter = int(time.time() * 1000)
    published = 0
    sleep_interval = 1.0 / rate if rate > 0 else 0.05
    
    try:
        while True:
            now = datetime.now(timezone.utc)
            event = generate_trip_event(context, trip_id_counter, now)
            producer.send(topic, value=event)
            trip_id_counter += 1
            published += 1
            
            # Injection de 2% de doublons
            if random.random() < 0.02:
                producer.send(topic, value=event)
                
            if published % 100 == 0:
                print(f"[KAFKA] {published} événements publiés...")
                
            time.sleep(sleep_interval)
    except KeyboardInterrupt:
        print("\n[INFO] Arrêt de la publication Kafka demandé par l'utilisateur.")
    finally:
        producer.flush()
        producer.close()
        print("[INFO] Producteur Kafka fermé proprement.")

def main():
    parser = argparse.ArgumentParser(description="Générateur de données Pedali.ma")
    parser.add_argument("--mode", choices=["file", "kafka"], default="file", help="Mode de fonctionnement : file (batch) ou kafka (streaming)")
    parser.add_argument("--n", type=int, default=50000, help="Nombre d'événements à générer (mode file)")
    parser.add_argument("--output", type=str, default="data/trips_history.jsonl", help="Chemin du fichier de sortie (mode file)")
    parser.add_argument("--rate", type=int, default=20, help="Débit en événements/seconde (mode kafka)")
    parser.add_argument("--topic", type=str, default="trips", help="Topic Kafka de destination (mode kafka)")
    parser.add_argument("--bootstrap-servers", type=str, default="localhost:9092", help="Adresses des serveurs Kafka (mode kafka)")
    
    args = parser.parse_args()
    
    if args.mode == "file":
        run_file_mode(args.output, args.n)
    elif args.mode == "kafka":
        run_kafka_mode(args.topic, args.bootstrap_servers, args.rate)

if __name__ == "__main__":
    main()
