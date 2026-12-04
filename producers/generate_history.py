"""Génère un historique (format identique aux messages Kafka bruts) dans ./landing pour alimenter Databricks.

Usage : docker compose run --rm --no-deps producers python generate_history.py --days 3
Produit : landing/kafka/topic=temperature/history_*.parquet  et  landing/kafka/topic=weather/history_*.parquet
"""
import argparse
import math
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd

from sim_core import SCENARIOS, VehicleSim, build_payloads, fmt, load_ref

import json


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--days", type=int, default=3)
    ap.add_argument("--step", type=int, default=30, help="secondes entre deux mesures")
    ap.add_argument("--out", default="/landing/kafka")
    a = ap.parse_args()

    products, vehicles, shipments = load_ref()
    rng = random.Random(42)
    end = datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0) - timedelta(minutes=5)
    start = end - timedelta(days=a.days)
    sims = {v: VehicleSim(v, float(products[shipments[v]["product_id"]]["t_min"]),
                          float(products[shipments[v]["product_id"]]["t_max"]), seed=i)
            for i, v in enumerate(vehicles)}
    next_sc = {v: start + timedelta(hours=rng.uniform(1, 4)) for v in vehicles}
    dur = {"door_open": (240, 420), "compressor_failure": (1200, 1800), "heatwave": (900, 1200),
           "stuck_sensor": (240, 420), "dropout": (300, 420)}

    rows, off, ts = [], 0, start
    while ts < end:
        ext = 17 + 5 * math.sin(2 * math.pi * (ts.hour - 9) / 24)
        for vid, sim in sims.items():
            if not sim.active(ts) and ts >= next_sc[vid]:
                sc = rng.choice(SCENARIOS)
                sim.start_scenario(sc, ts, rng.randint(*dur[sc]))
                next_sc[vid] = ts + timedelta(hours=rng.uniform(3, 7))
            temp, door = sim.step(ts, a.step, ext)
            if temp is None:
                continue
            ev = ts
            if rng.random() < 0.005:
                ev = ts - timedelta(seconds=rng.uniform(35, 90))
            for value in build_payloads(vid, ev, temp, door, rng):
                rows.append({"kafka_partition": 0, "kafka_offset": off, "kafka_ts": ts, "msg_key": vid, "value": value})
                off += 1
        ts += timedelta(seconds=a.step)

    tag = end.strftime("%Y%m%d%H%M%S")
    d_t = Path(a.out) / "topic=temperature"
    d_t.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(rows).to_parquet(d_t / f"history_{tag}.parquet", index=False,
                                  coerce_timestamps="us", allow_truncated_timestamps=True)

    # météo synthétique horaire (marquée source=history-sim)
    wrows, t, woff = [], start.replace(minute=0, second=0), 0
    while t < end:
        for v in vehicles.values():
            city = v["home_city"]
            temp = round(16 + 6 * math.sin(2 * math.pi * (t.hour - 9) / 24) + rng.gauss(0, 0.5), 1)
            wrows.append({"kafka_partition": 0, "kafka_offset": woff, "kafka_ts": t, "msg_key": city,
                          "value": json.dumps({"location": city, "event_time": fmt(t), "ext_temp": temp,
                                               "weather_code": 1, "wind_speed": None if rng.random() < 0.05 else round(rng.uniform(2, 25), 1),
                                               "source": "history-sim"})})
            woff += 1
        t += timedelta(hours=1)
    # une ville apparaît une fois par véhicule : on retire les doublons exacts de la table météo (clé ville + heure)
    wdf = pd.DataFrame(wrows).drop_duplicates(subset=["msg_key", "value"])
    d_w = Path(a.out) / "topic=weather"
    d_w.mkdir(parents=True, exist_ok=True)
    wdf.to_parquet(d_w / f"history_{tag}.parquet", index=False, coerce_timestamps="us", allow_truncated_timestamps=True)
    print(f"Historique généré : {len(rows)} messages capteurs, {len(wdf)} messages météo ({start} -> {end})")


if __name__ == "__main__":
    main()
