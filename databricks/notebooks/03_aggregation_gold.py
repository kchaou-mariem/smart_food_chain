# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Agrégation GOLD (schéma en étoile)
# MAGIC **Fait central** : `fact_temperature_minute` (1 ligne = véhicule x minute), >= 1 000 lignes.
# MAGIC **Dimensions** : `dim_vehicle`, `dim_product`, `dim_shipment`, `dim_date`, `dim_severity`.
# MAGIC **Second fait** : `fact_alert` (1 ligne = alerte). **Agrégat** : `agg_shipment_risk`.
# MAGIC
# MAGIC Relations : `fact.vehicle_id -> dim_vehicle`, `fact.product_id -> dim_product`, `fact.shipment_id -> dim_shipment`, `fact.date_key -> dim_date`, `fact_alert.severity_level -> dim_severity`.

# COMMAND ----------
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "tp_decisionnel_dbx_groupe_XX")
CATALOG = dbutils.widgets.get("catalog")
S, G = f"{CATALOG}.silver", f"{CATALOG}.gold"

def save(df, name):
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{G}.{name}")
    print(f"{G}.{name}: {spark.table(f'{G}.{name}').count()} lignes")

# COMMAND ----------
# Dimensions
save(spark.table(f"{S}.vehicle"), "dim_vehicle")
save(spark.table(f"{S}.product"), "dim_product")
save(spark.table(f"{S}.shipment"), "dim_shipment")
save(spark.table(f"{S}.dim_date").withColumn("is_weekend", F.col("day_name").isin("Saturday", "Sunday")), "dim_date")
save(spark.createDataFrame([(0, "AUCUNE", "green"), (1, "INFORMATION", "blue"), (2, "AVERTISSEMENT", "orange"),
                            (3, "CRITIQUE", "red")], "severity_level int, severity_name string, color string"), "dim_severity")

# COMMAND ----------
# Fait central : agrégation à la minute
m = spark.table(f"{S}.sensor_measurement")
fact = (m.withColumn("minute_ts", F.date_trunc("minute", "event_ts"))
    .groupBy("vehicle_id", "shipment_id", "product_id", "minute_ts")
    .agg(F.round(F.avg("temperature_c"), 2).alias("avg_temp_c"), F.min("temperature_c").alias("min_temp_c"),
         F.max("temperature_c").alias("max_temp_c"), F.count("*").alias("n_readings"),
         F.sum(F.col("is_out_of_range").cast("int")).alias("n_out_of_range"),
         F.max(F.col("door_open").cast("int")).alias("door_open_flag"),
         F.round(F.avg("ext_temp_c"), 1).alias("avg_ext_temp_c"))
    .withColumn("date_key", F.col("minute_ts").cast("date"))
    .withColumn("is_out_of_range_minute", F.col("n_out_of_range") > 0))
save(fact, "fact_temperature_minute")

# COMMAND ----------
# Second fait : alertes
if spark.catalog.tableExists(f"{S}.alert"):
    a = spark.table(f"{S}.alert")
    fact_alert = (a.withColumn("severity_level", F.when(F.col("severity") == "CRITIQUE", 3)
                                                   .when(F.col("severity") == "AVERTISSEMENT", 2).otherwise(1))
        .withColumn("date_key", F.col("opened_at").cast("date"))
        .withColumn("duration_min", F.round((F.unix_timestamp(F.coalesce("closed_at", "updated_at")) - F.unix_timestamp("opened_at")) / 60, 1))
        .select("alert_id", "vehicle_id", "shipment_id", "event_type", "severity_level", "status", "opened_at", "closed_at",
                "duration_min", "date_key", "details"))
    save(fact_alert, "fact_alert")

# COMMAND ----------
# Agrégat métier : risque par expédition (minutes hors plage vs tolérance du produit)
risk = (spark.table(f"{G}.fact_temperature_minute").groupBy("shipment_id", "vehicle_id", "product_id")
    .agg(F.sum(F.col("is_out_of_range_minute").cast("int")).alias("exposure_min"), F.count("*").alias("total_min"))
    .join(spark.table(f"{G}.dim_product").select("product_id", "product_name", "tolerance_min"), "product_id")
    .withColumn("tolerance_pct", F.round(F.col("exposure_min") / F.col("tolerance_min") * 100, 1))
    .withColumn("risk_label", F.when(F.col("tolerance_pct") > 75, "CRITIQUE").when(F.col("tolerance_pct") >= 25, "AVERTISSEMENT")
                               .when(F.col("exposure_min") > 0, "INFORMATION").otherwise("NORMAL")))
save(risk, "agg_shipment_risk")

# COMMAND ----------
# Vues pour le dashboard
spark.sql(f"""CREATE OR REPLACE VIEW {G}.v_kpi_vehicle_day AS
SELECT f.date_key, f.vehicle_id, v.vehicle_type, p.product_name,
       ROUND(AVG(f.avg_temp_c),2) AS avg_temp_c, MAX(f.max_temp_c) AS max_temp_c,
       SUM(f.n_readings) AS readings, SUM(f.n_out_of_range) AS readings_out_of_range,
       ROUND(100.0*SUM(f.n_out_of_range)/SUM(f.n_readings),2) AS pct_out_of_range
FROM {G}.fact_temperature_minute f
JOIN {G}.dim_vehicle v ON v.vehicle_id=f.vehicle_id
JOIN {G}.dim_product p ON p.product_id=f.product_id
GROUP BY f.date_key, f.vehicle_id, v.vehicle_type, p.product_name""")

# Optimisation Delta (best effort : selon le type de compute)
for t, cols in (("fact_temperature_minute", "vehicle_id, minute_ts"), ("fact_alert", "vehicle_id")):
    try:
        spark.sql(f"OPTIMIZE {G}.{t} ZORDER BY ({cols})")
        print("OPTIMIZE ok :", t)
    except Exception as e:
        print("OPTIMIZE ignoré pour", t, ":", str(e)[:100])

# COMMAND ----------
display(spark.sql(f"SELECT * FROM {G}.v_kpi_vehicle_day ORDER BY date_key DESC, vehicle_id LIMIT 20"))
