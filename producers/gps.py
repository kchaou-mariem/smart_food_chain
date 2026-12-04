"""Producteur GPS (topic 'gps'). Itinéraires réels via OSRM, repli en ligne droite si l'API est indisponible."""
import bisect
import math
import os
import random
import time
from datetime import datetime, timezone

import requests

from common import get_producer, log, send
from sim_core import fmt, load_ref


def haversine(a, b): # calculer la distance entre deux points GPS a et b (lat, lon) en mètres
    R = 6371000.0
    la1, lo1, la2, lo2 = map(math.radians, (a[0], a[1], b[0], b[1]))
    h = math.sin((la2 - la1) / 2) ** 2 + math.cos(la1) * math.cos(la2) * math.sin((lo2 - lo1) / 2) ** 2
    return 2 * R * math.asin(math.sqrt(h))


def fetch_route(o, d, osrm): # demander la route à ORSM # ca retourne une liste de points [(lat, lon), (lat, lon), ...] représentant la route entre l'origine o et la destination d, en utilisant l'API OSRM. Si l'API est indisponible, on retourne une ligne droite entre o et d.
    url = f"{osrm}/route/v1/driving/{o[1]},{o[0]};{d[1]},{d[0]}?overview=full&geometries=geojson"
    try:
        r = requests.get(url, timeout=20)
        coords = r.json()["routes"][0]["geometry"]["coordinates"]
        return [(lat, lon) for lon, lat in coords]
    except Exception as e:
        log.warning("OSRM indisponible (%s) -> ligne droite", e)
        return [(o[0] + (d[0] - o[0]) * i / 50, o[1] + (d[1] - o[1]) * i / 50) for i in range(51)]


class Route:
    def __init__(self, pts):
        self.pts = pts
        self.cum = [0.0]
        for a, b in zip(pts, pts[1:]):
            self.cum.append(self.cum[-1] + haversine(a, b))
        self.total = max(self.cum[-1], 1.0)

    def position(self, dist):
        d = dist % (2 * self.total)
        if d > self.total:                      # aller-retour
            d = 2 * self.total - d
        i = min(max(bisect.bisect_right(self.cum, d) - 1, 0), len(self.pts) - 2)
        seg = max(self.cum[i + 1] - self.cum[i], 1e-9)
        f = (d - self.cum[i]) / seg
        a, b = self.pts[i], self.pts[i + 1]
        return a[0] + (b[0] - a[0]) * f, a[1] + (b[1] - a[1]) * f


def run(): #la boucle , À chaque tour : dist[vid] += speed / 3.6 * speedup * interval (chaque 5s on a un nouveau tour)
    bootstrap = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
    interval = float(os.getenv("GPS_INTERVAL_SEC", "5"))
    speedup = float(os.getenv("GPS_SPEEDUP", "10"))
    osrm = os.getenv("OSRM_URL", "https://router.project-osrm.org")
    _, vehicles, _ = load_ref()
    producer = get_producer(bootstrap)
    rng = random.Random()
    routes, dist = {}, {}
    for vid, v in vehicles.items():
        o, d = (float(v["origin_lat"]), float(v["origin_lon"])), (float(v["dest_lat"]), float(v["dest_lon"]))
        if v["vehicle_type"] == "TRUCK":
            routes[vid] = Route(fetch_route(o, d, osrm))
            log.info("Route %s : %.0f km", vid, routes[vid].total / 1000)
        dist[vid] = 0.0
    log.info("GPS démarré")
    while True:
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        for vid, v in vehicles.items():
            if vid in routes:
                speed = rng.uniform(60, 85)
                dist[vid] += speed / 3.6 * speedup * interval
                lat, lon = routes[vid].position(dist[vid])
            else:
                lat, lon, speed = float(v["origin_lat"]), float(v["origin_lon"]), 0.0
            send(producer, "gps", vid, {"vehicle_id": vid, "event_time": fmt(now),
                                        "lat": round(lat, 6), "lon": round(lon, 6), "speed_kmh": round(speed, 1)})
        producer.flush()
        time.sleep(interval)
