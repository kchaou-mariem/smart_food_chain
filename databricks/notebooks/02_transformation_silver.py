# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Transformation SILVER
# MAGIC Nettoyage, typage, dédoublonnage, gestion des nulls, enrichissement par l'API météo.
# MAGIC Silver est **reconstruit intégralement** depuis Bronze à chaque exécution (idempotent).
# MAGIC
# MAGIC | Transformation obligatoire | Implémentation |
# MAGIC |---|---|
# MAGIC | Conversion DateKey STRING -> DATE | `silver.dim_date.date_key` et `silver.sensor_measurement.date_key` (`yyyyMMdd` -> DATE) |
# MAGIC | Dédoublonnage sur clés primaires | `(vehicle_id, event_ts)`, `(location, event_ts)`, `alert_id` (dernière version) |
# MAGIC | Nulls -> 0.0 | `wind_speed`, `speed_kmh`. **Exception justifiée** : une température nulle est *rejetée* (0 °C est une mesure valide) |
# MAGIC | Enrichissement API | jointure avec la météo Open-Meteo (température extérieure à l'heure de la mesure) |

# COMMAND ----------
from pyspark.sql import functions as F
from pyspark.sql.window import Window

dbutils.widgets.text("catalog", "tp_decisionnel_dbx_Groupe_02")
CATALOG = dbutils.widgets.get("catalog")
B, S = f"{CATALOG}.bronze", f"{CATALOG}.silver"
try:
    spark.conf.set("spark.sql.ansi.enabled", "false")     # dates invalides -> null (sans erreur)
except Exception:
    pass

def save(df, name):
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{S}.{name}")
    print(f"{S}.{name}: {spark.table(f'{S}.{name}').count()} lignes")

# COMMAND ----------
# MAGIC %md ## Référentiels

# COMMAND ----------
dim_product = (spark.table(f"{B}.ref_products")
    .select("product_id", F.trim("product_name").alias("product_name"), F.col("t_min").cast("double"),
            F.col("t_max").cast("double"), F.col("tolerance_min").cast("double")).dropDuplicates(["product_id"]))
dim_vehicle = (spark.table(f"{B}.ref_vehicles")
    .select(F.upper(F.trim("vehicle_id")).alias("vehicle_id"), "vehicle_type", "home_city", "dest_city",
            F.col("origin_lat").cast("double"), F.col("origin_lon").cast("double")).dropDuplicates(["vehicle_id"]))
dim_shipment = (spark.table(f"{B}.ref_shipments")
    .select("shipment_id", F.upper(F.trim("vehicle_id")).alias("vehicle_id"), "product_id",
            F.expr("try_to_timestamp(departure_ts, 'yyyy-MM-dd HH:mm:ss')").alias("departure_ts"), "destination")
    .dropDuplicates(["shipment_id"]))
# Conversion DateKey STRING 'yyyyMMdd' -> DATE
dim_date = (spark.table(f"{B}.date_raw")
    .select(F.expr("try_to_timestamp(date_key, 'yyyyMMdd')").cast("date").alias("date_key"), "day_name",
            F.col("month").cast("int").alias("month"), F.col("year").cast("int").alias("year"),
            F.col("day").cast("int").alias("day")).dropDuplicates(["date_key"]))
for df, n in ((dim_product, "product"), (dim_vehicle, "vehicle"), (dim_shipment, "shipment"), (dim_date, "dim_date")):
    save(df, n)

# COMMAND ----------
# MAGIC %md ## Source principale : capteurs (qualité dégradée : doublons, casse, dates invalides, nulls, °F)

# COMMAND ----------
sensor_schema = ("sensor_id string, vehicle_id string, event_time string, date_key string, "
                 "temperature double, unit string, door_open boolean")
parsed = (spark.table(f"{B}.sensor_raw")
    .select(F.from_json("value", sensor_schema).alias("j"), "kafka_ts", "_batch_id", "_ingestion_date")
    .select("j.*", "kafka_ts", "_batch_id", "_ingestion_date"))

typed = (parsed
    .withColumn("vehicle_id", F.upper(F.trim("vehicle_id")))                                     # casse
    .withColumn("event_ts", F.expr("try_to_timestamp(event_time, 'yyyy-MM-dd HH:mm:ss')"))       # dates invalides -> null
    .withColumn("temperature_c", F.round(F.when(F.upper("unit") == "F", (F.col("temperature") - 32) * 5 / 9)
                                         .otherwise(F.col("temperature")), 2))                    # Fahrenheit -> Celsius
    .withColumn("date_key", F.expr("try_to_timestamp(date_key, 'yyyyMMdd')").cast("date"))        # STRING -> DATE
    .withColumn("door_open", F.coalesce("door_open", F.lit(False))))

reason = (F.when(F.col("vehicle_id").isNull(), "vehicle_null")
           .when(F.col("event_ts").isNull(), "invalid_date")
           .when(F.col("temperature_c").isNull(), "temperature_null")
           .when(~F.col("temperature_c").between(-50, 80), "out_of_bounds"))
flagged = typed.withColumn("reject_reason", reason)
rejected = flagged.filter("reject_reason IS NOT NULL")
valid = flagged.filter("reject_reason IS NULL").drop("reject_reason")

n_valid_before_dedup = valid.count()
valid = valid.dropDuplicates(["vehicle_id", "event_ts"])        # dédoublonnage sur la clé primaire
save(rejected, "sensor_rejected")

# COMMAND ----------
# MAGIC %md ## Sources complémentaires : météo (API) et GPS

# COMMAND ----------
weather = (spark.table(f"{B}.weather_raw")
    .select(F.from_json("value", "location string, event_time string, ext_temp double, weather_code int, wind_speed double, source string").alias("j"))
    .select("j.*")
    .withColumn("event_ts", F.expr("try_to_timestamp(event_time, 'yyyy-MM-dd HH:mm:ss')"))
    .filter("event_ts IS NOT NULL AND location IS NOT NULL AND ext_temp IS NOT NULL")
    .withColumn("wind_speed", F.coalesce("wind_speed", F.lit(0.0)))                                # null -> 0.0
    .dropDuplicates(["location", "event_ts"]).drop("event_time"))
save(weather, "weather_observation")

weather_hourly = (weather.withColumn("hour_ts", F.date_trunc("hour", "event_ts"))
    .groupBy(F.col("location").alias("w_location"), F.col("hour_ts").alias("w_hour_ts"))
    .agg(F.round(F.avg("ext_temp"), 1).alias("ext_temp_c")))

if spark.catalog.tableExists(f"{B}.gps_raw"):
    gps = (spark.table(f"{B}.gps_raw")
        .select(F.from_json("value", "vehicle_id string, event_time string, lat double, lon double, speed_kmh double").alias("j"))
        .select("j.*")
        .withColumn("vehicle_id", F.upper(F.trim("vehicle_id")))
        .withColumn("event_ts", F.expr("try_to_timestamp(event_time, 'yyyy-MM-dd HH:mm:ss')"))
        .filter("event_ts IS NOT NULL AND lat IS NOT NULL AND lon IS NOT NULL")
        .withColumn("speed_kmh", F.coalesce("speed_kmh", F.lit(0.0)))                              # null -> 0.0
        .dropDuplicates(["vehicle_id", "event_ts"]).drop("event_time"))
    save(gps, "gps_position")

# COMMAND ----------
# MAGIC %md ## Enrichissement : mesures + véhicule + expédition + produit + météo (API)

# COMMAND ----------
m = (valid.alias("m")
     .join(dim_vehicle.select("vehicle_id", "home_city", "vehicle_type"), "vehicle_id", "left")
     .join(dim_shipment.select("vehicle_id", "shipment_id", "product_id"), "vehicle_id", "left")
     .join(dim_product.select("product_id", "t_min", "t_max"), "product_id", "left")
     .withColumn("hour_ts", F.date_trunc("hour", "event_ts"))
     .join(weather_hourly, (F.col("home_city") == F.col("w_location")) & (F.col("hour_ts") == F.col("w_hour_ts")), "left")
     .withColumn("is_out_of_range", (F.col("temperature_c") < F.col("t_min")) | (F.col("temperature_c") > F.col("t_max")))
     .select("vehicle_id", "shipment_id", "product_id", "event_ts", "date_key", "temperature_c", "door_open",
             "t_min", "t_max", "is_out_of_range", "ext_temp_c", "sensor_id", "kafka_ts", "_batch_id"))
save(m, "sensor_measurement")

# COMMAND ----------
# MAGIC %md ## Alertes : dernière version de chaque alerte (dédoublonnage sur alert_id)

# COMMAND ----------
if spark.catalog.tableExists(f"{B}.alert_raw"):
    w = Window.partitionBy("alert_id").orderBy(F.col("updated_at").desc(), F.col("closed_at").desc_nulls_last())
    alert = (spark.table(f"{B}.alert_raw")
        .withColumn("vehicle_id", F.upper(F.trim("vehicle_id")))
        .withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn", "_ingestion_date", "_source_file", "_source_api", "_batch_id", "batch_id"))
    save(alert, "alert")

# COMMAND ----------
# Rapport de qualité (preuve de la gestion de l'hétérogénéité)
raw_n = spark.table(f"{B}.sensor_raw").count()
rep = [("bronze_sensor_rows", raw_n), ("rejected_rows", rejected.count()),
       ("valid_before_dedup", n_valid_before_dedup), ("duplicates_removed", n_valid_before_dedup - valid.count()),
       ("silver_rows", spark.table(f"{S}.sensor_measurement").count())]
rep += [(f"rejected_{r['reject_reason']}", r["count"]) for r in rejected.groupBy("reject_reason").count().collect()]
spark.createDataFrame(rep, "metric string, value long").write.mode("overwrite").saveAsTable(f"{S}.dq_report")
display(spark.table(f"{S}.dq_report"))
