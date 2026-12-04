# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Ingestion BRONZE (Auto Loader)
# MAGIC Données brutes **telles que reçues** + 3 colonnes techniques : `_ingestion_date`, `_source_file` / `_source_api`, `_batch_id`.
# MAGIC
# MAGIC | Table Bronze | Source | Type |
# MAGIC |---|---|---|
# MAGIC | `sensor_raw` | Capteurs de température (Kafka -> Spark -> Parquet) | **Source principale, qualité dégradée** |
# MAGIC | `weather_raw` | API Open-Meteo | API complémentaire |
# MAGIC | `gps_raw` | GPS (itinéraires OSRM) | API complémentaire |
# MAGIC | `alert_raw` | Alertes produites par Spark (état) | Flux dérivé |
# MAGIC | `ref_*` | CSV référentiels (produits, véhicules, expéditions) | Fichiers CSV |
# MAGIC | `date_raw` | Calendrier généré (DateKey en STRING) | Référentiel |
# MAGIC
# MAGIC **Auto Loader** (`cloudFiles`) : ingestion incrémentale, ne relit que les nouveaux fichiers (checkpoint) ; `trigger(availableNow=True)` = traitement batch de tout ce qui est arrivé.

# COMMAND ----------
from datetime import datetime
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "tp_decisionnel_dbx_groupe_XX")
dbutils.widgets.text("batch_id", "")
dbutils.widgets.dropdown("use_autoloader", "true", ["true", "false"])
CATALOG = dbutils.widgets.get("catalog")
BATCH_ID = dbutils.widgets.get("batch_id") or datetime.utcnow().strftime("%Y%m%d%H%M%S")
USE_AL = dbutils.widgets.get("use_autoloader") == "true"
BASE = f"/Volumes/{CATALOG}/bronze/raw_landing"
print("catalog:", CATALOG, "| batch_id:", BATCH_ID, "| autoloader:", USE_AL)

def add_tech(df, source_api=None):
    return (df.withColumn("_ingestion_date", F.current_timestamp())
              .withColumn("_source_file", F.col("_metadata.file_path"))
              .withColumn("_source_api", F.lit(source_api).cast("string"))
              .withColumn("_batch_id", F.lit(BATCH_ID)))

# COMMAND ----------
def ingest_stream_dir(path, table, source_api=None):
    target = f"{CATALOG}.bronze.{table}"
    if USE_AL:
        df = (spark.readStream.format("cloudFiles").option("cloudFiles.format", "parquet")
              .option("cloudFiles.schemaLocation", f"{BASE}/_checkpoints/{table}/schema").load(path))
        (add_tech(df, source_api).writeStream.option("checkpointLocation", f"{BASE}/_checkpoints/{table}/cp")
            .trigger(availableNow=True).toTable(target).awaitTermination())
    else:   # repli : relecture complète (idempotent grâce à overwrite)
        (add_tech(spark.read.parquet(path), source_api).write.mode("overwrite")
            .option("overwriteSchema", "true").saveAsTable(target))
    print(f"{target}: {spark.table(target).count()} lignes")

ingest_stream_dir(f"{BASE}/kafka/topic=temperature", "sensor_raw")
ingest_stream_dir(f"{BASE}/kafka/topic=weather", "weather_raw", "open-meteo")
try:
    ingest_stream_dir(f"{BASE}/kafka/topic=gps", "gps_raw", "osrm")
except Exception as e:
    print("GPS : pas encore de fichiers (", str(e)[:80], ")")
try:
    ingest_stream_dir(f"{BASE}/alerts", "alert_raw")
except Exception as e:
    print("Alertes : pas encore de fichiers (", str(e)[:80], ")")

# COMMAND ----------
# Référentiels CSV (rechargés intégralement à chaque exécution)
for name in ("products", "vehicles", "shipments"):
    df = spark.read.option("header", True).csv(f"{BASE}/ref/{name}.csv")
    add_tech(df).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.bronze.ref_{name}")
    print(f"ref_{name}: {spark.table(f'{CATALOG}.bronze.ref_{name}').count()} lignes")

# Calendrier : DateKey volontairement en STRING 'yyyyMMdd' (conversion en DATE faite en Silver)
cal = spark.sql("SELECT explode(sequence(to_date('2026-01-01'), to_date('2027-12-31'), interval 1 day)) AS d")
date_raw = cal.select(F.date_format("d", "yyyyMMdd").alias("date_key"), F.date_format("d", "EEEE").alias("day_name"),
                      F.date_format("d", "MM").alias("month"), F.date_format("d", "yyyy").alias("year"),
                      F.date_format("d", "dd").alias("day"))
(date_raw.withColumn("_ingestion_date", F.current_timestamp()).withColumn("_source_file", F.lit("generated"))
    .withColumn("_source_api", F.lit(None).cast("string")).withColumn("_batch_id", F.lit(BATCH_ID))
    .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.bronze.date_raw"))
print("Bronze terminé.")
