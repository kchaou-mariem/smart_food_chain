# Databricks notebook source
# MAGIC %md
# MAGIC # 00 - Configuration Unity Catalog
# MAGIC Crée le catalogue `tp_decisionnel_dbx_groupe_XX`, les schémas `bronze / silver / gold` et le Volume `raw_landing`.
# MAGIC **Remplacez XX par votre numéro de groupe** dans le widget ci-dessous. Nommage : minuscules, chiffres et `_` uniquement.

# COMMAND ----------
dbutils.widgets.text("catalog", "tp_decisionnel_dbx_groupe_XX")
CATALOG = dbutils.widgets.get("catalog")
assert CATALOG.replace("_", "").isalnum() and CATALOG == CATALOG.lower(), "Nom invalide (minuscules, chiffres, _)"

# COMMAND ----------
spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")
for schema in ("bronze", "silver", "gold"):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.bronze.raw_landing")
display(spark.sql(f"SHOW SCHEMAS IN {CATALOG}"))
print(f"Volume prêt : /Volumes/{CATALOG}/bronze/raw_landing")

# COMMAND ----------
# MAGIC %md
# MAGIC Si `CREATE CATALOG` est refusé (stockage racine absent), créez le catalogue via l'interface :
# MAGIC *Catalog > + > Add a catalog* (type Standard), puis relancez ce notebook.
