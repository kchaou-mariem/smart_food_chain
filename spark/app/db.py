import psycopg2
from psycopg2.extras import execute_values

from config import PG


def upsert(sql, rows, page_size=500): # recoit la requete sql dans son parametre sql et la transmet à postgres
    """Exécute un INSERT ... VALUES %s ... ON CONFLICT en une transaction (idempotent)."""
    if not rows:
        return
    conn = psycopg2.connect(**PG)
    try:
        with conn, conn.cursor() as cur:
            execute_values(cur, sql, rows, page_size=page_size)
    finally:
        conn.close()


# C’est dans sinks.py que les appels à upsert construisent les requêtes avec ON CONFLICT. 
#dasn les requetes on utilise on conflict pour si une ligne ayant déjà la même clé existe, PostgreSQL met à jour ses statistiques au lieu d’insérer un doublon.