import psycopg2
from psycopg2.extras import execute_values

from config import PG


def upsert(sql, rows, page_size=500):
    """Exécute un INSERT ... VALUES %s ... ON CONFLICT en une transaction (idempotent)."""
    if not rows:
        return
    conn = psycopg2.connect(**PG)
    try:
        with conn, conn.cursor() as cur:
            execute_values(cur, sql, rows, page_size=page_size)
    finally:
        conn.close()
