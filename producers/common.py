import json
import logging
import time

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("producers")

# état partagé entre threads : température extérieure par ville (alimentée par weather.py)
SHARED = {"ext_temp": {}} # dictionnaire {ville: température} weather.py met à jour la température extérieure par ville toutes les 5 minutes, et les capteurs (sensors.py) l'utilisent pour simuler la température dans les véhicules ...c le seul lien entre les deux threads


def get_producer(bootstrap): # créer un producteur Kafka avec reconnexion automatique si le broker n'est pas encore disponible (30 tentatives, 3 s d'attente entre chaque)
    for i in range(30):
        try:
            return KafkaProducer(bootstrap_servers=bootstrap, acks="all", linger_ms=50, retries=5)
        except NoBrokersAvailable:
            log.warning("Kafka indisponible, nouvelle tentative (%d/30)...", i + 1)
            time.sleep(3)
    raise RuntimeError("Impossible de se connecter à Kafka")


def send(producer, topic, key, value):
    if not isinstance(value, (bytes, str)):
        value = json.dumps(value)
    if isinstance(value, str):
        value = value.encode("utf-8")
    producer.send(topic, key=key.encode("utf-8"), value=value)
