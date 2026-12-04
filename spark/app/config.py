import os


KAFKA = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
PG = dict(host=os.getenv("POSTGRES_HOST", "postgres"), port=5432, dbname=os.getenv("POSTGRES_DB", "smartfoodchain"),
          user=os.getenv("POSTGRES_USER", "sfc"), password=os.getenv("POSTGRES_PASSWORD", "sfc_password"))
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "/checkpoints")
LANDING_DIR = os.getenv("LANDING_DIR", "/landing")
REF_DIR = os.getenv("REF_DIR", "/data/ref")

WATERMARK = os.getenv("WATERMARK_DELAY", "2 minutes")
TRIGGER = os.getenv("TRIGGER_INTERVAL", "10 seconds")
RAW_EXPORT_TRIGGER = os.getenv("RAW_EXPORT_INTERVAL", "60 seconds")
SESSION_GAP = "30 seconds"
ALERT_SINK = os.getenv("ALERT_SINK", "kafka").lower()
