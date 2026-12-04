"""Producteur météo (topic 'weather') : API Open-Meteo, source complémentaire hétérogène."""
import os
import time
from datetime import datetime, timezone

import requests

from common import SHARED, get_producer, log, send
from sim_core import fmt, load_ref

URL = "https://api.open-meteo.com/v1/forecast" #api qui fournit la météo en temps réel pour une latitude et une longitude données


def run():
    bootstrap = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
    poll = float(os.getenv("WEATHER_POLL_SEC", "300"))
    _, vehicles, _ = load_ref()
    cities = {}
    for v in vehicles.values():
        cities[v["home_city"]] = (float(v["origin_lat"]), float(v["origin_lon"])) # dictionnaire {ville: (lat, lon)} pour chaque véhicule #ici on prend la ville d'origine du véhicule pour récupérer la météo de cette ville
    producer = get_producer(bootstrap) # crée un producteur Kafka avec reconnexion automatique si le broker n'est pas encore disponible (30 tentatives, 3 s d'attente entre chaque)
    log.info("Météo démarrée pour %s", list(cities))
    while True: # boucle infinie pour récupérer la météo toutes les 5 minutes
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        for city, (lat, lon) in cities.items():
            try:
                r = requests.get(URL, params={"latitude": lat, "longitude": lon,
                                              "current": "temperature_2m,weather_code,wind_speed_10m"}, timeout=20) # récupère la météo en temps réel pour chaque ville à partir de l'API Open-Meteo, current = "temperature_2m,weather_code,wind_speed_10m" pour récupérer la température, le code météo ( 0 = ensoleillé, 1 = partiellement nuageux, 2 = nuageux, 3 = orageux ) et la vitesse du vent
                cur = r.json()["current"]
                SHARED["ext_temp"][city] = float(cur["temperature_2m"]) # met à jour la température extérieure par ville toutes les 5 minutes, et les capteurs (sensors.py) l'utilisent pour simuler la température dans les véhicules ...c le seul lien entre les deux threads
                send(producer, "weather", city, {"location": city, "event_time": fmt(now),
                                                 "ext_temp": cur["temperature_2m"], "weather_code": cur["weather_code"],
                                                 "wind_speed": cur["wind_speed_10m"], "source": "open-meteo"}) # envoie un message Kafka avec la météo pour chaque ville à partir de l'API Open-Meteo
                log.info("Météo %s : %s °C", city, cur["temperature_2m"])
            except Exception as e:
                log.warning("Open-Meteo indisponible pour %s (%s) -> valeur par défaut 20 °C", city, e)
        producer.flush()
        time.sleep(poll)
