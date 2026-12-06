-- Schéma PostgreSQL (SQL standard, sans extension). Tous les temps sont en UTC (TIMESTAMP sans fuseau).

-- ===================== Référentiels (chargés depuis data/ref) =====================
CREATE TABLE ref_products  (product_id TEXT PRIMARY KEY, product_name TEXT, t_min DOUBLE PRECISION, t_max DOUBLE PRECISION, tolerance_min DOUBLE PRECISION);
CREATE TABLE ref_vehicles  (vehicle_id TEXT PRIMARY KEY, vehicle_type TEXT, home_city TEXT, origin_lat DOUBLE PRECISION, origin_lon DOUBLE PRECISION, dest_city TEXT, dest_lat DOUBLE PRECISION, dest_lon DOUBLE PRECISION);
CREATE TABLE ref_shipments (shipment_id TEXT PRIMARY KEY, vehicle_id TEXT REFERENCES ref_vehicles, product_id TEXT REFERENCES ref_products, departure_ts TIMESTAMP, destination TEXT);

COPY ref_products  FROM '/ref/products.csv'  WITH (FORMAT csv, HEADER true);
COPY ref_vehicles  FROM '/ref/vehicles.csv'  WITH (FORMAT csv, HEADER true);
COPY ref_shipments FROM '/ref/shipments.csv' WITH (FORMAT csv, HEADER true);

-- ===================== Données temps réel =====================
-- Mesures nettoyées (clé primaire = écriture idempotente : rejouer un batch ne crée aucun doublon)
CREATE TABLE measurements (
    vehicle_id  TEXT NOT NULL,
    event_time  TIMESTAMP NOT NULL,
    sensor_id   TEXT,
    temperature DOUBLE PRECISION NOT NULL,
    door_open   BOOLEAN,
    PRIMARY KEY (vehicle_id, event_time)
);
CREATE INDEX idx_measurements_time ON measurements (event_time);

CREATE TABLE gps_positions (
    vehicle_id TEXT NOT NULL, event_time TIMESTAMP NOT NULL,
    lat DOUBLE PRECISION, lon DOUBLE PRECISION, speed_kmh DOUBLE PRECISION,
    PRIMARY KEY (vehicle_id, event_time)
);
CREATE INDEX idx_gps_time ON gps_positions (event_time);

CREATE TABLE weather_obs (
    location TEXT NOT NULL, event_time TIMESTAMP NOT NULL,
    ext_temp DOUBLE PRECISION, weather_code INT, wind_speed DOUBLE PRECISION,
    PRIMARY KEY (location, event_time)
);

-- Moyenne glissante (fenêtre 5 min, pas 1 min) calculée par Spark
CREATE TABLE window_stats (
    vehicle_id TEXT NOT NULL, window_start TIMESTAMP NOT NULL, window_end TIMESTAMP NOT NULL,
    avg_temp DOUBLE PRECISION, min_temp DOUBLE PRECISION, max_temp DOUBLE PRECISION, n_readings INT,
    PRIMARY KEY (vehicle_id, window_start)
);

-- Alertes : une ligne par session, mise à jour par alert_id ; statut ACTIVE / CLOSED
CREATE TABLE alerts (
    alert_id       TEXT PRIMARY KEY,
    vehicle_id     TEXT NOT NULL,
    shipment_id    TEXT,
    event_type     TEXT NOT NULL,
    severity       TEXT NOT NULL,        -- INFORMATION | AVERTISSEMENT | CRITIQUE
    severity_level SMALLINT NOT NULL,    -- 1 | 2 | 3
    status         TEXT NOT NULL,        -- ACTIVE | CLOSED
    opened_at      TIMESTAMP NOT NULL,
    updated_at     TIMESTAMP NOT NULL,
    closed_at      TIMESTAMP,
    duration_sec   BIGINT NOT NULL,
    max_deviation  DOUBLE PRECISION NOT NULL,
    details        TEXT
);
CREATE INDEX idx_alerts_status ON alerts (status, severity_level DESC);

-- Monitoring du pipeline (StreamingQueryListener + latence bout en bout)
CREATE TABLE stream_metrics (
    id BIGSERIAL PRIMARY KEY,
    ts TIMESTAMP NOT NULL, query_name TEXT, batch_id BIGINT,
    input_rows BIGINT, input_rows_per_sec DOUBLE PRECISION, processed_rows_per_sec DOUBLE PRECISION,
    duration_ms BIGINT, state_rows BIGINT, dropped_by_watermark BIGINT, avg_latency_sec DOUBLE PRECISION
);
CREATE INDEX idx_metrics_ts ON stream_metrics (ts);

-- ===================== Vues pour Grafana =====================
CREATE VIEW v_latest_temperature AS
SELECT DISTINCT ON (vehicle_id) vehicle_id, event_time, temperature, door_open
FROM measurements ORDER BY vehicle_id, event_time DESC;

-- Les expositions sont la somme des durées des sessions température hors plage.
CREATE VIEW exposure AS
SELECT a.shipment_id, a.vehicle_id, SUM(a.duration_sec)::DOUBLE PRECISION AS exposure_sec,
       SUM(a.duration_sec) / (p.tolerance_min * 60.0) * 100.0 AS tolerance_pct,
       MAX(a.updated_at) AS updated_at
FROM alerts a
JOIN ref_shipments s ON s.shipment_id = a.shipment_id
JOIN ref_products p ON p.product_id = s.product_id
WHERE a.event_type = 'TEMP_OUT_OF_RANGE'
GROUP BY a.shipment_id, a.vehicle_id, p.tolerance_min;

-- Vue de contrôle : absence de mesure ou dernière mesure trop ancienne.
CREATE VIEW v_stale_vehicles AS
SELECT v.vehicle_id, l.event_time AS last_seen,
       EXTRACT(EPOCH FROM (NOW() - l.event_time))::DOUBLE PRECISION AS silence_sec
FROM ref_vehicles v
LEFT JOIN v_latest_temperature l ON l.vehicle_id = v.vehicle_id
WHERE l.event_time IS NULL OR l.event_time < NOW() - INTERVAL '120 seconds';

-- Alerte précoce : dernière mesure anormale, sans attendre la clôture de session Spark.
CREATE VIEW v_current_anomalies AS
SELECT l.vehicle_id, s.shipment_id, p.product_name, l.event_time AS last_seen,
       l.temperature, p.t_min, p.t_max, COALESCE(l.door_open, FALSE) AS door_open,
       CASE
           WHEN COALESCE(l.door_open, FALSE)
                AND (l.temperature < p.t_min OR l.temperature > p.t_max) THEN 'PORTE + TEMPERATURE'
           WHEN COALESCE(l.door_open, FALSE) THEN 'PORTE OUVERTE'
           ELSE 'TEMPERATURE HORS PLAGE'
       END AS anomalie,
       st.debut_anomalie,
       ROUND(EXTRACT(EPOCH FROM (l.event_time - st.debut_anomalie))::numeric, 0)::bigint AS duree_sec,
       st.ecart_max AS max_deviation,
       CASE
           WHEN COALESCE(l.door_open, FALSE)
                AND EXTRACT(EPOCH FROM (l.event_time - st.debut_anomalie)) > 300 THEN 3
           WHEN COALESCE(l.door_open, FALSE)
                AND EXTRACT(EPOCH FROM (l.event_time - st.debut_anomalie)) >= 120 THEN 2
           WHEN COALESCE(l.door_open, FALSE) THEN 1
           WHEN st.ecart_max > 3
                OR EXTRACT(EPOCH FROM (l.event_time - st.debut_anomalie)) > 600 THEN 3
           WHEN st.ecart_max >= 1
                OR EXTRACT(EPOCH FROM (l.event_time - st.debut_anomalie)) >= 120 THEN 2
           ELSE 1
       END AS severity_level,
       CASE
           WHEN COALESCE(l.door_open, FALSE)
                AND EXTRACT(EPOCH FROM (l.event_time - st.debut_anomalie)) > 300 THEN 'CRITIQUE'
           WHEN COALESCE(l.door_open, FALSE)
                AND EXTRACT(EPOCH FROM (l.event_time - st.debut_anomalie)) >= 120 THEN 'AVERTISSEMENT'
           WHEN COALESCE(l.door_open, FALSE) THEN 'INFORMATION'
           WHEN st.ecart_max > 3
                OR EXTRACT(EPOCH FROM (l.event_time - st.debut_anomalie)) > 600 THEN 'CRITIQUE'
           WHEN st.ecart_max >= 1
                OR EXTRACT(EPOCH FROM (l.event_time - st.debut_anomalie)) >= 120 THEN 'AVERTISSEMENT'
           ELSE 'INFORMATION'
       END AS severity
FROM v_latest_temperature l
JOIN ref_shipments s ON s.vehicle_id = l.vehicle_id
JOIN ref_products p ON p.product_id = s.product_id
CROSS JOIN LATERAL (
    SELECT MIN(m.event_time) AS debut_anomalie,
           MAX(GREATEST(p.t_min - m.temperature, m.temperature - p.t_max, 0.0)) AS ecart_max
    FROM measurements m
    WHERE m.vehicle_id = l.vehicle_id
      AND m.event_time <= l.event_time
      AND (COALESCE(m.door_open, FALSE)
           OR m.temperature < p.t_min OR m.temperature > p.t_max)
      AND m.event_time > COALESCE((
          SELECT MAX(x.event_time)
          FROM measurements x
          WHERE x.vehicle_id = l.vehicle_id
            AND x.event_time < l.event_time
            AND NOT (COALESCE(x.door_open, FALSE)
                     OR x.temperature < p.t_min OR x.temperature > p.t_max)
      ), TIMESTAMP '1970-01-01')
) st
WHERE (COALESCE(l.door_open, FALSE) OR l.temperature < p.t_min OR l.temperature > p.t_max)
  AND l.event_time >= (NOW() AT TIME ZONE 'UTC') - INTERVAL '2 minutes';

-- Règle 6.3 : si plusieurs règles se déclenchent, le niveau le plus élevé est retenu
CREATE VIEW v_vehicle_status AS
SELECT v.vehicle_id, v.vehicle_type, s.shipment_id, p.product_name, p.t_min, p.t_max,
       l.temperature, l.event_time AS last_seen,
       GREATEST(COALESCE(a.max_sev, 0), COALESCE(c.severity_level, 0)) AS max_sev,
       CASE GREATEST(COALESCE(a.max_sev, 0), COALESCE(c.severity_level, 0))
            WHEN 3 THEN 'CRITIQUE' WHEN 2 THEN 'AVERTISSEMENT'
            WHEN 1 THEN 'INFORMATION' ELSE 'NORMAL' END AS status_label
FROM ref_vehicles v
JOIN ref_shipments s ON s.vehicle_id = v.vehicle_id
JOIN ref_products  p ON p.product_id = s.product_id
LEFT JOIN v_latest_temperature l ON l.vehicle_id = v.vehicle_id
LEFT JOIN v_current_anomalies c ON c.vehicle_id = v.vehicle_id
LEFT JOIN (SELECT vehicle_id, MAX(severity_level) AS max_sev
           FROM alerts
           WHERE closed_at > (NOW() AT TIME ZONE 'UTC') - INTERVAL '10 minutes'
           GROUP BY vehicle_id) a
       ON a.vehicle_id = v.vehicle_id;

CREATE VIEW v_shipment_risk AS
SELECT e.shipment_id, e.vehicle_id, p.product_name,
       ROUND((e.exposure_sec / 60.0)::numeric, 1) AS exposure_min, p.tolerance_min,
       ROUND(e.tolerance_pct::numeric, 1) AS tolerance_pct,
       CASE WHEN e.tolerance_pct > 75 THEN 'CRITIQUE' WHEN e.tolerance_pct >= 25 THEN 'AVERTISSEMENT'
            WHEN e.exposure_sec > 0 THEN 'INFORMATION' ELSE 'NORMAL' END AS risk_label,
       e.updated_at
FROM exposure e
JOIN ref_shipments s ON s.shipment_id = e.shipment_id
JOIN ref_products  p ON p.product_id = s.product_id;
