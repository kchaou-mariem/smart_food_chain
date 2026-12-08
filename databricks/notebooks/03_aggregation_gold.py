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
# Relations : on retire d'abord les anciennes contraintes (faits puis dimensions) pour pouvoir réécrire les tables
FACTS = {"fact_temperature_minute": ["fk_vehicle", "fk_product", "fk_shipment", "fk_date", "pk_fact_temperature_minute"],
         "fact_alert": ["fk_alert_vehicle", "fk_alert_shipment", "fk_alert_severity", "fk_alert_date", "pk_fact_alert"]}
DIMS = {"dim_vehicle": "pk_dim_vehicle", "dim_product": "pk_dim_product", "dim_shipment": "pk_dim_shipment",
        "dim_date": "pk_dim_date", "dim_severity": "pk_dim_severity"}

def sql_try(stmt):
    try:
        spark.sql(stmt)
    except Exception as e:
        print("ignoré :", stmt[:70], "->", str(e)[:90])

for t, names in FACTS.items():
    for n in names:
        sql_try(f"ALTER TABLE {G}.{t} DROP CONSTRAINT IF EXISTS {n}")
for t, n in DIMS.items():
    sql_try(f"ALTER TABLE {G}.{t} DROP CONSTRAINT IF EXISTS {n} CASCADE")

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
# MAGIC %md
# MAGIC ## Relations du schéma en étoile
# MAGIC Clés primaires et étrangères **informatives** de Unity Catalog (non imposées, mais visibles dans *Catalog Explorer > Relationships* et reconnues par Power BI).

# COMMAND ----------
def add_pk(table, cols):
    for c in cols:
        sql_try(f"ALTER TABLE {G}.{table} ALTER COLUMN {c} SET NOT NULL")
    sql_try(f"ALTER TABLE {G}.{table} ADD CONSTRAINT pk_{table} PRIMARY KEY ({', '.join(cols)})")

def add_fk(table, name, col, dim, dim_col):
    sql_try(f"ALTER TABLE {G}.{table} ADD CONSTRAINT {name} FOREIGN KEY ({col}) REFERENCES {G}.{dim}({dim_col})")

for dim, col in (("dim_vehicle", "vehicle_id"), ("dim_product", "product_id"), ("dim_shipment", "shipment_id"),
                 ("dim_date", "date_key"), ("dim_severity", "severity_level")):
    add_pk(dim, [col])

add_pk("fact_temperature_minute", ["vehicle_id", "minute_ts"])
add_fk("fact_temperature_minute", "fk_vehicle", "vehicle_id", "dim_vehicle", "vehicle_id")
add_fk("fact_temperature_minute", "fk_product", "product_id", "dim_product", "product_id")
add_fk("fact_temperature_minute", "fk_shipment", "shipment_id", "dim_shipment", "shipment_id")
add_fk("fact_temperature_minute", "fk_date", "date_key", "dim_date", "date_key")

if spark.catalog.tableExists(f"{G}.fact_alert"):
    add_pk("fact_alert", ["alert_id"])
    add_fk("fact_alert", "fk_alert_vehicle", "vehicle_id", "dim_vehicle", "vehicle_id")
    add_fk("fact_alert", "fk_alert_shipment", "shipment_id", "dim_shipment", "shipment_id")
    add_fk("fact_alert", "fk_alert_severity", "severity_level", "dim_severity", "severity_level")
    add_fk("fact_alert", "fk_alert_date", "date_key", "dim_date", "date_key")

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

# Statistiques pour l'optimiseur (best effort)
for t in ("fact_temperature_minute", "fact_alert", "dim_vehicle", "dim_product", "dim_shipment", "dim_date"):
    sql_try(f"ANALYZE TABLE {G}.{t} COMPUTE STATISTICS FOR ALL COLUMNS")

# Contrôle de l'exigence : fait >= 1 000 lignes et >= 2 dimensions
n_fact = spark.table(f"{G}.fact_temperature_minute").count()
print("fact_temperature_minute :", n_fact, "lignes ->", "OK" if n_fact >= 1000 else "INSUFFISANT (générer plus d'historique)")

# COMMAND ----------
display(spark.sql(f"SELECT * FROM {G}.v_kpi_vehicle_day ORDER BY date_key DESC, vehicle_id LIMIT 20"))
