-- Alertes précoces : anomalie visible tant que la dernière mesure récente est anormale.
BEGIN;

CREATE OR REPLACE VIEW v_current_anomalies AS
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

CREATE OR REPLACE VIEW v_vehicle_status AS
SELECT v.vehicle_id, v.vehicle_type, s.shipment_id, p.product_name, p.t_min, p.t_max,
       l.temperature, l.event_time AS last_seen,
       GREATEST(COALESCE(a.max_sev, 0), COALESCE(c.severity_level, 0)) AS max_sev,
       CASE GREATEST(COALESCE(a.max_sev, 0), COALESCE(c.severity_level, 0))
            WHEN 3 THEN 'CRITIQUE' WHEN 2 THEN 'AVERTISSEMENT'
            WHEN 1 THEN 'INFORMATION' ELSE 'NORMAL' END AS status_label
FROM ref_vehicles v
JOIN ref_shipments s ON s.vehicle_id = v.vehicle_id
JOIN ref_products p ON p.product_id = s.product_id
LEFT JOIN v_latest_temperature l ON l.vehicle_id = v.vehicle_id
LEFT JOIN v_current_anomalies c ON c.vehicle_id = v.vehicle_id
LEFT JOIN (
    SELECT vehicle_id, MAX(severity_level) AS max_sev
    FROM alerts
    WHERE closed_at > (NOW() AT TIME ZONE 'UTC') - INTERVAL '10 minutes'
    GROUP BY vehicle_id
) a ON a.vehicle_id = v.vehicle_id;

COMMIT;
