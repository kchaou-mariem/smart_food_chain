"""Pipeline Spark : mesures, fenêtres glissantes et sessions d'alerte."""
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, DoubleType, StringType, StructField, StructType

import sinks
from config import (ALERT_SINK, CHECKPOINT_DIR, KAFKA, LANDING_DIR, RAW_EXPORT_TRIGGER,
                    REF_DIR, SESSION_GAP, TRIGGER, WATERMARK)
from metrics import MetricsListener

SENSOR_SCHEMA = StructType([
    StructField("sensor_id", StringType()), StructField("vehicle_id", StringType()),
    StructField("event_time", StringType()), StructField("date_key", StringType()),
    StructField("temperature", DoubleType()), StructField("unit", StringType()),
    StructField("door_open", BooleanType()),
])


def kafka_stream(spark, topics, max_offsets=5000): # lit un flux Kafka pour les topics spécifiés, avec un nombre maximal d'offsets par micro-batch. Retourne un DataFrame Spark. # cette fonction est appelée par clean_temperature, reference_temperature et main pour lire les flux Kafka temperature, gps et weather.
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA).option("subscribe", topics) # quel broker Kafka et quels topics lire
            .option("startingOffsets", "earliest").option("maxOffsetsPerTrigger", max_offsets)# nombre maximal d'offsets(lignes) par micro-batch
            .option("failOnDataLoss", "false").load()) # si un offset est manquant, ne pas planter le job Spark mais continuer avec les offsets disponibles


def clean_temperature(spark): # lit le flux Kafka 'temperature', normalise les mesures, rejette les lignes invalides et pose le watermark. Retourne un DataFrame Spark avec les colonnes : sensor_id, vehicle_id, event_time, temp_c, door_open. # cette fonction est appelée par reference_temperature et main pour lire le flux Kafka temperature et nettoyer les données.
    """Normalise les mesures, rejette les lignes invalides et pose le watermark."""
    j = kafka_stream(spark, "temperature").select(
        F.from_json(F.col("value").cast("string"), SENSOR_SCHEMA).alias("j")).select("j.*")
    return (j.withColumn("vehicle_id", F.upper(F.trim("vehicle_id")))
             .withColumn("event_time", F.to_timestamp("event_time", "yyyy-MM-dd HH:mm:ss"))
             .withColumn("temp_c", F.round(F.when(F.upper("unit") == "F",
                                                   (F.col("temperature") - 32) * 5 / 9) # convertit la température en Celsius si l'unité est Fahrenheit, sinon garde la température telle quelle
                                           .otherwise(F.col("temperature")), 2)) # arrondit la température à 2 décimales
             .withColumn("door_open", F.coalesce("door_open", F.lit(False))) # remplace les valeurs nulles de door_open par False
             .filter(F.col("vehicle_id").isNotNull() & F.col("event_time").isNotNull()# filtre les lignes avec vehicle_id et event_time non nulls
                     & F.col("temp_c").isNotNull() & F.col("temp_c").between(-50, 80)) # filtre les lignes avec temp_c non null et entre -50 et 80 °C
             .select("sensor_id", "vehicle_id", "event_time", "temp_c", "door_open")
             .withWatermark("event_time", WATERMARK)) # pose un watermark sur la colonne event_time pour gérer les données en retard (late data) dans les agrégations de fenêtres et de sessions


def load_reference(spark): # construire la table des seuils de température pour chaque produit.(static)
    """Charge les seuils produit pour la jointure stream-static."""
    v = pd.read_csv(f"{REF_DIR}/vehicles.csv")[["vehicle_id"]]
    s = pd.read_csv(f"{REF_DIR}/shipments.csv")[["shipment_id", "vehicle_id", "product_id"]]
    p = pd.read_csv(f"{REF_DIR}/products.csv")
    ref = v.merge(s, on="vehicle_id").merge(p, on="product_id")[
        ["vehicle_id", "shipment_id", "t_min", "t_max"]].astype(
        {"t_min": "float64", "t_max": "float64"})
    return F.broadcast(spark.createDataFrame(ref)) # La table est minuscule : on la copie partout au lieu de déplacer les mesures.(broadcasting)

def ckpt(name): #retourne le chemin du répertoire de checkpoint pour un nom donné.
    return f"{CHECKPOINT_DIR}/{name}"




def reference_temperature(spark): # faire la jointure stream-static (exple, avant jointure: TRK-01, 6,4 °C, 10:00:02 ... apres jointure: TRK-01, 6,4 °C, 10:00:02, 5.0 °C(min), 15.0 °C(max))
    """Mesures enrichies par les seuils du produit transporté."""
    return (clean_temperature(spark)
            .join(load_reference(spark), "vehicle_id", "inner")
            .select("vehicle_id", "shipment_id", "event_time", "temp_c", "door_open",
                    "t_min", "t_max"))


def session_aggregates(measures, condition, event_type): # measures:les mesures déjà nettoyées et enrichies avec les seuils produit, condition: la règle qui décide quelles mesures garder. Par exemple, porte ouverte ou température hors plage, event_type : le nom de l’épisode, par exemple "DOOR_OPEN" ou "TEMP_OUT_OF_RANGE".
    """Construit les agrégats d'un épisode, en temps événementiel."""
    selected = measures.filter(F.when(F.col("event_time").isNotNull(), condition))#Le filtre garde les lignes qui satisfont condition lorsque event_time existe. 
    if event_type == "DOOR_OPEN":
        selected = selected.withColumn("deviation", F.lit(0.0)) #Pour DOOR_OPEN, l’écart vaut 0, car l’anomalie est définie par l’état de la porte, pas par l’écart thermique.
    else:
        selected = selected.withColumn(
            "deviation",
            F.greatest(F.col("t_min") - F.col("temp_c"),
                       F.col("temp_c") - F.col("t_max"), F.lit(0.0))) #Il vaut zéro si la température est dans la plage, et indique de combien elle en sort sinon.(max(t_min - temp_c, temp_c - t_max, 0))


    return (selected
            .groupBy("vehicle_id", "shipment_id",
                     F.session_window("event_time", SESSION_GAP).alias("session")) #es mesures du même camion et de la même expédition sont regroupées si elles sont séparées par moins que SESSION_GAP
            .agg(F.min("event_time").alias("opened_at"), #calculer les agrégats de la session : ouverture, fermeture, dernier événement et écart maximal
                 F.max("event_time").alias("last_event_at"),
                 F.max("deviation").alias("max_deviation"))
            .withColumn("session_end", F.col("session.end")) #fin de session theorique = dernier événement + SESSION_GAP
            .withColumn("duration_sec", # durée de la session en secondes = dernier événement - ouverture (durée entre les mesures)
                        F.floor(F.col("last_event_at").cast("double")
                                - F.col("opened_at").cast("double")).cast("long"))
            .withColumn("event_type", F.lit(event_type)))

# En bref : la fonction sélectionne les mesures liées à un incident, regroupe celles qui sont proches dans le temps, puis calcule les informations nécessaires pour créer l’alerte de session.

def session_alerts(sessions): #transformer les sessions calculées precedemment en alertes pretes à envoyer aux sinks, elle attribue un identifiant unique à chaque alerte, calcule le niveau de gravité en fonction de la durée et de l’écart maximal, et formate les informations pour les sinks.
    """Formate les sessions finales pour les sinks et applique la grille de gravité."""
    duration = F.col("duration_sec") # F. = fonctions Spark SQL pour manipuler les colonnes d’un DataFrame. Ici, on récupère la colonne duration_sec de la session.
    deviation = F.col("max_deviation") #ecart maximal à la plage de prdt
    is_door = F.col("event_type") == "DOOR_OPEN" #true si l’alerte concerne une porte ouverte, false si elle concerne une température hors plage.
    #la gravité #3:critqiue , #2:avertissement, 1:information
    severity_level = (F.when(is_door & (duration > 300), 3) #niveau de gravité 3 (CRITIQUE) si la porte est ouverte depuis plus de 5 minutes, ou si la température est hors plage depuis plus de 10 minutes ou si l’écart maximal est supérieur à 3 °C.
                      .when(is_door & (duration >= 120), 2)
                      .when(is_door, 1)
                      .when((deviation > 3) | (duration > 600), 3)
                      .when((deviation >= 1) | (duration >= 120), 2)
                      .otherwise(1))
    return (sessions
            .withColumn("alert_id", F.concat_ws( # construire l'alerte 
                ":", "vehicle_id", "event_type", F.unix_timestamp("opened_at").cast("string")))
            .withColumn("severity_level", severity_level)
            .withColumn("severity", F.when(F.col("severity_level") == 3, "CRITIQUE")
                        .when(F.col("severity_level") == 2, "AVERTISSEMENT")
                        .otherwise("INFORMATION"))
            .withColumn("status", F.lit("CLOSED"))#car requete utilise append 
            .withColumn("updated_at", F.col("last_event_at"))
            .withColumn("closed_at", F.col("session_end"))
            .withColumn(
                "details", #pour une poste, le texte indique sa durée. pour une alerte de température, le texte indique sa durée et l’écart maximal. Le texte est formaté en français.
                F.when(is_door, F.format_string("porte ouverte pendant %d s", duration))
                .otherwise(F.format_string(
                    "température hors plage pendant %d s; écart maximal %.2f °C",
                    duration, deviation)))
            .select("alert_id", "vehicle_id", "shipment_id", "event_type", "severity",
                    "severity_level", "status", "opened_at", "updated_at", "closed_at",
                    "duration_sec", "max_deviation", "details"))
#session_alerts prend chaque session finalisée, calcule sa gravité et la met en forme pour l’enregistrement et l’envoi.

def start_alert_query(alert_rows, name):#démarre une requête de streaming Spark pour envoyer les alertes vers une sortie choisie : la console pour le prototype, ou les sinks habituels pour le fonctionnement normal.
    """Démarre un sink d'alertes avec un checkpoint propre à cette requête."""
    writer = (alert_rows.writeStream.queryName(name) #writestream: on ecrit un flux continu
              .option("checkpointLocation", ckpt(name))#indique à spark ou conserver sa progression et son etat pour reprendre le flux en cas de redémarrage
              .trigger(processingTime=TRIGGER)
              .outputMode("append"))
    if ALERT_SINK == "console":
        def show_batch(df, batch_id):
            print(f"[{name}] micro-batch {batch_id}", flush=True)
            df.show(20, truncate=False)

        return writer.foreachBatch(show_batch).start()
    if ALERT_SINK != "kafka":
        raise ValueError("ALERT_SINK doit être 'kafka' ou 'console'")
    return writer.foreachBatch(lambda df, batch_id: sinks.write_alerts(df, batch_id, name)).start() #Cette fonction écrit les alertes vers PostgreSQL, Parquet et le topic Kafka alerts


def main():
    if ALERT_SINK not in {"kafka", "console"}:
        raise ValueError("ALERT_SINK doit être 'kafka' ou 'console'")
    spark = SparkSession.builder.appName("SmartFoodChain").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(MetricsListener())

    # Export brut Kafka -> Parquet pour Databricks Bronze.
    raw = kafka_stream(spark, "temperature,gps,weather", max_offsets=20000).select(
        "topic", F.col("partition").alias("kafka_partition"), F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_ts"), F.col("key").cast("string").alias("msg_key"),
        F.col("value").cast("string").alias("value"))
    (raw.writeStream.queryName("raw_export").format("parquet").partitionBy("topic")
        .option("path", f"{LANDING_DIR}/kafka").option("checkpointLocation", ckpt("raw_export"))
        .trigger(processingTime=RAW_EXPORT_TRIGGER).outputMode("append").start())

    # Mesures propres -> PostgreSQL, dédoublonnées selon la clé métier.
    (clean_temperature(spark).dropDuplicates(["vehicle_id", "event_time"])
        .writeStream.queryName("measurements").foreachBatch(sinks.write_measurements)
        .option("checkpointLocation", ckpt("measurements_v2")).trigger(processingTime=TRIGGER)
        .outputMode("append").start())

    # Fenêtre glissante : moyenne mobile 5 min recalculée chaque minute.
    win = (clean_temperature(spark)
           .groupBy(F.window("event_time", "5 minutes", "1 minute"), "vehicle_id")
           .agg(F.avg("temp_c").alias("avg_temp"), F.min("temp_c").alias("min_temp"),
                F.max("temp_c").alias("max_temp"), F.count("*").alias("n")))
    (win.writeStream.queryName("windows").foreachBatch(sinks.write_windows)
        .option("checkpointLocation", ckpt("windows")).trigger(processingTime=TRIGGER)
        .outputMode("update").start())

    # Spark 3.5.3 ne supporte pas update pour les agrégations session_window.
    measures = reference_temperature(spark)
    door_sessions = session_aggregates(measures, F.col("door_open"), "DOOR_OPEN")
    temp_sessions = session_aggregates(
        measures, (F.col("temp_c") < F.col("t_min")) | (F.col("temp_c") > F.col("t_max")),
        "TEMP_OUT_OF_RANGE")
    start_alert_query(session_alerts(door_sessions), "door_sessions")
    start_alert_query(session_alerts(temp_sessions), "temperature_sessions")

    # GPS + météo -> PostgreSQL.
    gw = kafka_stream(spark, "gps,weather").select("topic", F.col("value").cast("string").alias("value"))
    (gw.writeStream.queryName("gps_weather").foreachBatch(sinks.write_gps_weather)
        .option("checkpointLocation", ckpt("gps_weather")).trigger(processingTime=TRIGGER)
        .outputMode("append").start())

    print("=== requêtes Spark démarrées ===", flush=True)
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
