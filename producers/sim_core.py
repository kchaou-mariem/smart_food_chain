"""Coeur de la simulation : dynamique thermique d'un véhicule + construction des messages.

Utilisé par le producteur live (sensors.py) ET par le générateur d'historique (generate_history.py).
Modèle : la température suit une loi du 1er ordre vers une consigne  dT/dt = (consigne - T) / tau.
"""
import csv
import json
import math
import os
import random
from pathlib import Path

SCENARIOS = ("door_open", "compressor_failure", "heatwave", "stuck_sensor", "dropout") # scénarios de défauts simulés pour les capteurs de température


def load_ref(ref_dir=None): #lit csv (products.csv, vehicles.csv, shipments.csv) pour connaitre la plage de température de chaque produit, la ville d'origine de chaque véhicule et le produit transporté par chaque véhicule.
    d = Path(ref_dir or os.getenv("REF_DIR", "/data/ref"))

    def rd(name):
        with open(d / name, newline="", encoding="utf-8") as f:
            return list(csv.DictReader(f))

    products = {r["product_id"]: r for r in rd("products.csv")} 
    vehicles = {r["vehicle_id"]: r for r in rd("vehicles.csv")}
    shipments = {r["vehicle_id"]: r for r in rd("shipments.csv")} # shipments.csv contient le mapping entre les véhicules et les produits transportés, chaque ligne contient un vehicle_id et un product_id
    return products, vehicles, shipments


def fmt(ts):
    return ts.strftime("%Y-%m-%d %H:%M:%S")


class VehicleSim: # simule la dynamique thermique d'un véhicule (température intérieure) en fonction de la température extérieure, de la consigne du produit transporté et des scénarios de défauts (porte ouverte, panne du compresseur, canicule, capteur bloqué, perte de signal). (consigne = température cible du produit transporté, tau = constante de temps de la dynamique thermique, door = porte ouverte ou fermée)
    def __init__(self, vehicle_id, t_min, t_max, seed=None):
        self.vehicle_id = vehicle_id
        self.target = (t_min + t_max) / 2.0
        self.temp = self.target
        self.rng = random.Random(seed)
        self.scenario = None
        self.until = None
        self.stuck_value = None

    def start_scenario(self, name, now, duration_sec): # démarre un scénario de défaut pour le véhicule, avec une durée en secondes. Le scénario peut être "door_open", "compressor_failure", "heatwave", "stuck_sensor" ou "dropout". La température intérieure du véhicule sera affectée par le scénario jusqu'à la fin de la durée.
        from datetime import timedelta
        self.scenario = name
        self.until = now + timedelta(seconds=duration_sec)
        self.stuck_value = None

    def active(self, now): # retourne le nom du scénario actif pour le véhicule, ou None si aucun scénario n'est actif. Si le scénario est terminé (now >= self.until), on réinitialise self.scenario à None.
        if self.scenario and now >= self.until:
            self.scenario = None
        return self.scenario

    def step(self, now, dt, ext_temp): # avance de dt secondes la simulation de la temperature intérieure du véhicule, en fonction de la température extérieure ext_temp. Retourne un tuple (mesure_ou_None, porte_ouverte). La mesure est None si le scénario actif est "dropout" (perte de signal). La porte est True si le scénario actif est "door_open" (porte ouverte).
        """Avance de dt secondes. Retourne (mesure_ou_None, porte_ouverte)."""
        sc = self.active(now)
        setpoint, tau, door = self.target, 60.0, False
        if sc == "door_open":
            setpoint, tau, door = max(ext_temp, self.target + 8.0), 240.0, True
        elif sc == "compressor_failure":
            setpoint, tau = self.target + 15.0, 6000.0      # dérive lente ~1.5 °C / 10 min
        elif sc == "heatwave":
            setpoint, tau = self.target + 6.0, 1800.0
        self.temp += (setpoint - self.temp) * dt / tau
        seasonal = 0.2 * math.sin(2 * math.pi * now.timestamp() / 7200.0)
        reading = round(self.temp + seasonal + self.rng.gauss(0, 0.1), 2)
        if sc == "dropout":
            return None, door
        if sc == "stuck_sensor":
            if self.stuck_value is None:
                self.stuck_value = reading
            return self.stuck_value, door
        return reading, door


def build_payloads(vehicle_id, event_ts, temp, door, rng, dirty=True): # injecte des défauts de qualité dans les messages JSON générés pour le véhicule. Retourne une liste de 1 ou 2 messages JSON (2 = doublon). Les défauts peuvent être : casse incohérente du vehicle_id, valeur manquante de température, date invalide, température en Fahrenheit.
    """Construit 1 ou 2 messages JSON (2 = doublon). Injecte des défauts de qualité (source 'sale')."""
    p = {
        "sensor_id": f"S-{vehicle_id}",
        "vehicle_id": vehicle_id,
        "event_time": fmt(event_ts),
        "date_key": event_ts.strftime("%Y%m%d"),
        "temperature": temp,
        "unit": "C",
        "door_open": door,
    }
    if dirty:
        if rng.random() < 0.01:
            p["vehicle_id"] = vehicle_id.lower()              # casse incohérente
        if rng.random() < 0.005:
            p["temperature"] = None                          # valeur manquante
        if rng.random() < 0.005:
            p["event_time"] = "invalid-date"                 # date invalide
        if rng.random() < 0.01 and p["temperature"] is not None:
            p["temperature"] = round(temp * 9 / 5 + 32, 2)   # capteur en Fahrenheit
            p["unit"] = "F"
    s = json.dumps(p)
    return [s, s] if (dirty and rng.random() < 0.02) else [s]     # doublon
