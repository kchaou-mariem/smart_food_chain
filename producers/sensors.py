"""Producteur des capteurs de température (topic 'temperature')."""
import json
import os
import random
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from common import SHARED, get_producer, log, send
from sim_core import SCENARIOS, VehicleSim, build_payloads, load_ref

CONTROL_FILE = Path("/control/scenarios.jsonl")
DURATIONS = {"door_open": (240, 420), "compressor_failure": (1200, 1800), "heatwave": (900, 1200),
             "stuck_sensor": (240, 420), "dropout": (300, 420)}


def run():
    bootstrap = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
    interval = float(os.getenv("SIM_INTERVAL_SEC", "2"))
    auto = os.getenv("AUTO_SCENARIOS", "true").lower() == "true"
    auto_every = float(os.getenv("AUTO_INTERVAL_SEC", "420"))
    products, vehicles, shipments = load_ref()
    producer = get_producer(bootstrap)
    rng = random.Random()
    sims = {}
    for vid in vehicles:
        p = products[shipments[vid]["product_id"]]
        sims[vid] = VehicleSim(vid, float(p["t_min"]), float(p["t_max"]))
    offset = 0
    next_auto = time.time() + 120
    log.info("Capteurs démarrés pour %s (intervalle %ss)", list(sims), interval)

    while True:
        loop_start = time.time()
        now = datetime.now(timezone.utc).replace(tzinfo=None)

        # 1) scénarios manuels (inject.py)
        if CONTROL_FILE.exists():
            lines = CONTROL_FILE.read_text().splitlines()
            for line in lines[offset:]:
                try:
                    cmd = json.loads(line)
                    sims[cmd["vehicle_id"]].start_scenario(cmd["scenario"], now, int(cmd["duration"]))
                    log.info("SCENARIO manuel : %s", cmd)
                except Exception as e:
                    log.warning("commande ignorée %s (%s)", line, e)
            offset = len(lines)

        # 2) scénarios automatiques
        if auto and time.time() >= next_auto:
            idle = [v for v, s in sims.items() if not s.active(now)]
            if idle:
                vid, sc = rng.choice(idle), rng.choice(SCENARIOS)
                dur = rng.randint(*DURATIONS[sc])
                sims[vid].start_scenario(sc, now, dur)
                log.info("SCENARIO auto : %s sur %s pendant %ss", sc, vid, dur)
            next_auto = time.time() + auto_every

        # 3) un message par véhicule
        for vid, sim in sims.items():
            ext = SHARED["ext_temp"].get(vehicles[vid]["home_city"], 20.0)
            temp, door = sim.step(now, interval, ext)
            if temp is None:
                continue
            ev_ts = now
            r = rng.random()
            if r < 0.005:
                ev_ts = now - timedelta(seconds=rng.uniform(35, 90))      # donnée tardive (< watermark)
            elif r < 0.006:
                ev_ts = now - timedelta(seconds=rng.uniform(180, 300))    # très tardive (> watermark : ignorée)
            for payload in build_payloads(vid, ev_ts, temp, door, rng):
                send(producer, "temperature", vid, payload)
        producer.flush()
        time.sleep(max(0.0, interval - (time.time() - loop_start)))
