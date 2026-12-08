# Databricks notebook source
# MAGIC %md
# MAGIC # 00 - Configuration Unity Catalog
# MAGIC Crée le catalogue `tp_decisionnel_dbx_Groupe_02`, les schémas `bronze / silver / gold` et le Volume `raw_landing`.


# COMMAND ----------
dbutils.widgets.text("catalog", "tp_decisionnel_db_groupe_02")
CATALOG = dbutils.widgets.get("catalog")
assert CATALOG.replace("_", "").isalnum() and CATALOG == CATALOG.lower(), "Nom invalide (minuscules, chiffres, _)"

# COMMAND ----------
spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")
for schema in ("bronze", "silver", "gold"):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.bronze.raw_landing")
display(spark.sql(f"SHOW SCHEMAS IN {CATALOG}"))
print(f"Volume prêt : /Volumes/{CATALOG}/bronze/raw_landing")

