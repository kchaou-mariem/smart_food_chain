import os


KAFKA = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
PG = dict(host=os.getenv("POSTGRES_HOST", "postgres"), port=5432, dbname=os.getenv("POSTGRES_DB", "smartfoodchain"),
          user=os.getenv("POSTGRES_USER", "sfc"), password=os.getenv("POSTGRES_PASSWORD", "sfc_password"))
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "/checkpoints") # répertoire pour stocker les points de contrôle de Spark Structured Streaming, pour permettre la reprise après un redémarrage ou une panne
LANDING_DIR = os.getenv("LANDING_DIR", "/landing")
REF_DIR = os.getenv("REF_DIR", "/data/ref") # répertoire contenant les fichiers CSV de référence (products.csv, vehicles.csv, shipments.csv) pour connaître la plage de température de chaque produit, la ville d'origine de chaque véhicule et le produit transporté par chaque véhicule

WATERMARK = os.getenv("WATERMARK_DELAY", "2 minutes")
TRIGGER = os.getenv("TRIGGER_INTERVAL", "10 seconds") # trigger = intervalle de temps entre deux traitements de flux (micro-batch) dans Spark Structured Streaming, toutes les 10 secondes
RAW_EXPORT_TRIGGER = os.getenv("RAW_EXPORT_INTERVAL", "60 seconds") # raw_export = export brut des données de capteurs (temperature, gps, weather) vers la base de données Postgres, toutes les 60 secondes
SESSION_GAP = "30 seconds" # session_gap = intervalle de temps pour définir une session de capteurs (temperature, gps, weather) dans Spark Structured Streaming, si aucun événement n'est reçu pendant 30 secondes, la session est considérée comme terminée
ALERT_SINK = os.getenv("ALERT_SINK", "kafka").lower() # alert_sink = destination des alertes générées par Spark Structured Streaming, peut être "kafka" ou "postgres"
