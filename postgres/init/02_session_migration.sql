-- Migration manuelle/initialisation des sessions; conserve l'ancienne table exposure si elle existe.
BEGIN;

ALTER TABLE alerts ADD COLUMN IF NOT EXISTS duration_sec BIGINT;
ALTER TABLE alerts ADD COLUMN IF NOT EXISTS max_deviation DOUBLE PRECISION;
UPDATE alerts SET duration_sec = COALESCE(duration_sec, 0),
                  max_deviation = COALESCE(max_deviation, 0.0);
ALTER TABLE alerts ALTER COLUMN duration_sec SET NOT NULL;
ALTER TABLE alerts ALTER COLUMN max_deviation SET NOT NULL;

DROP VIEW IF EXISTS v_shipment_risk;

DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM pg_class
        WHERE oid = to_regclass('public.exposure') AND relkind = 'r'
    ) THEN
        ALTER TABLE public.exposure RENAME TO exposure_legacy;
    END IF;
END;
$$;

CREATE OR REPLACE VIEW exposure AS
SELECT a.shipment_id, a.vehicle_id, SUM(a.duration_sec)::DOUBLE PRECISION AS exposure_sec,
       SUM(a.duration_sec) / (p.tolerance_min * 60.0) * 100.0 AS tolerance_pct,
       MAX(a.updated_at) AS updated_at
FROM alerts a
JOIN ref_shipments s ON s.shipment_id = a.shipment_id
JOIN ref_products p ON p.product_id = s.product_id
WHERE a.event_type = 'TEMP_OUT_OF_RANGE'
GROUP BY a.shipment_id, a.vehicle_id, p.tolerance_min;

CREATE OR REPLACE VIEW v_shipment_risk AS
SELECT e.shipment_id, e.vehicle_id, p.product_name,
       ROUND((e.exposure_sec / 60.0)::numeric, 1) AS exposure_min, p.tolerance_min,
       ROUND(e.tolerance_pct::numeric, 1) AS tolerance_pct,
       CASE WHEN e.tolerance_pct > 75 THEN 'CRITIQUE' WHEN e.tolerance_pct >= 25 THEN 'AVERTISSEMENT'
            WHEN e.exposure_sec > 0 THEN 'INFORMATION' ELSE 'NORMAL' END AS risk_label,
       e.updated_at
FROM exposure e
JOIN ref_shipments s ON s.shipment_id = e.shipment_id
JOIN ref_products p ON p.product_id = s.product_id;

CREATE OR REPLACE VIEW v_stale_vehicles AS
SELECT v.vehicle_id, l.event_time AS last_seen,
       EXTRACT(EPOCH FROM (NOW() - l.event_time))::DOUBLE PRECISION AS silence_sec
FROM ref_vehicles v
LEFT JOIN v_latest_temperature l ON l.vehicle_id = v.vehicle_id
WHERE l.event_time IS NULL OR l.event_time < NOW() - INTERVAL '120 seconds';

CREATE OR REPLACE VIEW v_vehicle_status AS
SELECT v.vehicle_id, v.vehicle_type, s.shipment_id, p.product_name, p.t_min, p.t_max,
       l.temperature, l.event_time AS last_seen, COALESCE(a.max_sev, 0) AS max_sev,
       CASE COALESCE(a.max_sev, 0) WHEN 3 THEN 'CRITIQUE' WHEN 2 THEN 'AVERTISSEMENT'
            WHEN 1 THEN 'INFORMATION' ELSE 'NORMAL' END AS status_label
FROM ref_vehicles v
JOIN ref_shipments s ON s.vehicle_id = v.vehicle_id
JOIN ref_products p ON p.product_id = s.product_id
LEFT JOIN v_latest_temperature l ON l.vehicle_id = v.vehicle_id
LEFT JOIN (
    SELECT vehicle_id, MAX(severity_level) AS max_sev
    FROM alerts
    WHERE closed_at > (NOW() AT TIME ZONE 'UTC') - INTERVAL '10 minutes'
    GROUP BY vehicle_id
) a ON a.vehicle_id = v.vehicle_id;

COMMIT;
