"""Fonctions foreachBatch pour les sinks PostgreSQL, Parquet et Kafka."""
import json
import os
from datetime import datetime, timezone

import pandas as pd
from pyspark.sql import functions as F

from config import KAFKA, LANDING_DIR
from db import upsert


def _now():
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _parse_ts(s):
    try:
        return datetime.strptime(s, "%Y-%m-%d %H:%M:%S")
    except Exception:
        return None


def write_measurements(df, batch_id):# ecrit les mesures de température et d'ouverture de porte dans la table measurements de PostgreSQL, et enregistre les métriques du flux dans stream_metrics.
    data = []
    latency_total = 0.0
    now = _now()
    for row in df.toLocalIterator():
        data.append((row.vehicle_id, row.event_time, row.sensor_id,
                     float(row.temp_c), bool(row.door_open)))
        latency_total += (now - row.event_time).total_seconds()
    upsert("INSERT INTO measurements (vehicle_id,event_time,sensor_id,temperature,door_open) VALUES %s "
           "ON CONFLICT (vehicle_id,event_time) DO NOTHING", data)
    if data:
        lat = latency_total / len(data)
        upsert("INSERT INTO stream_metrics (ts,query_name,batch_id,input_rows,avg_latency_sec) VALUES %s",
               [(now, "measurements_e2e", batch_id, len(data), lat)])


def write_windows(df, batch_id): # ecrit les statistiques de température par fenêtre de temps dans la table window_stats de PostgreSQL.
    data = [(r.vehicle_id, r.window.start, r.window.end, r.avg_temp, r.min_temp, r.max_temp, r.n)
            for r in df.toLocalIterator()]
    upsert("INSERT INTO window_stats (vehicle_id,window_start,window_end,avg_temp,min_temp,max_temp,n_readings) "
           "VALUES %s ON CONFLICT (vehicle_id,window_start) DO UPDATE SET window_end=EXCLUDED.window_end, "
           "avg_temp=EXCLUDED.avg_temp, min_temp=EXCLUDED.min_temp, max_temp=EXCLUDED.max_temp, "
           "n_readings=EXCLUDED.n_readings", data)


def write_alerts(df, batch_id, output_name): # ecrit les alertes dans la table alerts de PostgreSQL, dans un fichier Parquet et dans le topic Kafka alerts.
    rows_by_id = {}
    for row in df.toLocalIterator():
        previous = rows_by_id.get(row.alert_id)
        if previous is None or (row.updated_at, row.status == "CLOSED") >= (
                previous.updated_at, previous.status == "CLOSED"):
            rows_by_id[row.alert_id] = row
    alerts = list(rows_by_id.values())
    data = [(r.alert_id, r.vehicle_id, r.shipment_id, r.event_type, r.severity, r.severity_level,
             r.status, r.opened_at, r.updated_at, r.closed_at, r.duration_sec, r.max_deviation, r.details)
            for r in alerts]
    upsert("INSERT INTO alerts (alert_id,vehicle_id,shipment_id,event_type,severity,severity_level,status,"
           "opened_at,updated_at,closed_at,duration_sec,max_deviation,details) VALUES %s "
           "ON CONFLICT (alert_id) DO UPDATE SET severity=EXCLUDED.severity, "
           "severity_level=EXCLUDED.severity_level, status=EXCLUDED.status, updated_at=EXCLUDED.updated_at, "
           "closed_at=EXCLUDED.closed_at, duration_sec=EXCLUDED.duration_sec, "
           "max_deviation=EXCLUDED.max_deviation, details=EXCLUDED.details "
           "WHERE alerts.status <> 'CLOSED' OR EXCLUDED.status = 'CLOSED'", data)

    if alerts:
        path = f"{LANDING_DIR}/alerts/{output_name}/batch_id={batch_id}"
        os.makedirs(path, exist_ok=True)
        pdf = pd.DataFrame([(r.alert_id, r.vehicle_id, r.shipment_id, r.event_type, r.severity, r.status,
                             r.opened_at, r.updated_at, r.closed_at, r.duration_sec, r.max_deviation, r.details)
                            for r in alerts],
                           columns=["alert_id", "vehicle_id", "shipment_id", "event_type", "severity", "status",
                                    "opened_at", "updated_at", "closed_at", "duration_sec", "max_deviation", "details"])
        pdf.to_parquet(f"{path}/part-0.parquet", index=False, coerce_timestamps="us", allow_truncated_timestamps=True)

    kafka_rows = df.select(
        F.col("alert_id").cast("string").alias("key"),
        F.to_json(F.struct(*[F.col(column) for column in df.columns])).alias("value"))
    (kafka_rows.write.format("kafka")
     .option("kafka.bootstrap.servers", KAFKA)
     .option("topic", "alerts")
     .save())


def write_gps_weather(df, batch_id): # ecrit les positions GPS et les observations météo dans les tables gps_positions et weather_obs de PostgreSQL.
    gps, wx = [], []
    for r in df.toLocalIterator():
        try:
            m = json.loads(r.value)
            ts = _parse_ts(m.get("event_time"))
            if ts is None:
                continue
            if r.topic == "gps":
                gps.append((str(m["vehicle_id"]).upper().strip(), ts, m.get("lat"), m.get("lon"), m.get("speed_kmh") or 0.0))
            else:
                wx.append((m["location"], ts, m.get("ext_temp"), m.get("weather_code"), m.get("wind_speed") or 0.0))
        except Exception:
            continue
    upsert("INSERT INTO gps_positions (vehicle_id,event_time,lat,lon,speed_kmh) VALUES %s "
           "ON CONFLICT (vehicle_id,event_time) DO NOTHING", gps)
    upsert("INSERT INTO weather_obs (location,event_time,ext_temp,weather_code,wind_speed) VALUES %s "
           "ON CONFLICT (location,event_time) DO NOTHING", wx)
