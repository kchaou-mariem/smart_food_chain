-- Requêtes pour le Dashboard Databricks SQL (remplacer tp_decisionnel_dbx_groupe_XX)
-- Q1 : température moyenne par véhicule et par jour
SELECT date_key, vehicle_id, avg_temp_c FROM tp_decisionnel_dbx_groupe_XX.gold.v_kpi_vehicle_day ORDER BY date_key;

-- Q2 : % de relevés hors plage par véhicule
SELECT vehicle_id, ROUND(100.0*SUM(readings_out_of_range)/SUM(readings),2) AS pct_hors_plage
FROM tp_decisionnel_dbx_groupe_XX.gold.v_kpi_vehicle_day GROUP BY vehicle_id ORDER BY pct_hors_plage DESC;

-- Q3 : nombre d'alertes par type et gravité
SELECT a.event_type, s.severity_name, COUNT(*) AS nb
FROM tp_decisionnel_dbx_groupe_XX.gold.fact_alert a
JOIN tp_decisionnel_dbx_groupe_XX.gold.dim_severity s ON s.severity_level=a.severity_level
GROUP BY a.event_type, s.severity_name ORDER BY nb DESC;

-- Q4 : risque par expédition
SELECT shipment_id, product_name, exposure_min, tolerance_min, tolerance_pct, risk_label
FROM tp_decisionnel_dbx_groupe_XX.gold.agg_shipment_risk ORDER BY tolerance_pct DESC;

-- Q5 : température extérieure (API météo) vs température moyenne dans les véhicules, par jour
SELECT date_key, ROUND(AVG(avg_ext_temp_c),1) AS ext_c, ROUND(AVG(avg_temp_c),2) AS int_c
FROM tp_decisionnel_dbx_groupe_XX.gold.fact_temperature_minute GROUP BY date_key ORDER BY date_key;

-- Q6 : durée moyenne des alertes (minutes) par type
SELECT event_type, ROUND(AVG(duration_min),1) AS duree_moy_min
FROM tp_decisionnel_dbx_groupe_XX.gold.fact_alert GROUP BY event_type ORDER BY duree_moy_min DESC;
