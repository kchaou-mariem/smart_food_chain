"""Monitoring : chaque micro-batch publie ses métriques (StreamingQueryProgress) dans PostgreSQL -> Grafana."""
import math
from datetime import datetime, timezone

from pyspark.sql.streaming import StreamingQueryListener

from db import upsert


def _f(x):
    return None if x is None or (isinstance(x, float) and math.isnan(x)) else x


class MetricsListener(StreamingQueryListener):
    def onQueryStarted(self, event):
        print(f"[listener] requête démarrée : {event.name}", flush=True)

    def onQueryProgress(self, event):
        try:
            p = event.progress
            ops = p.stateOperators or []
            state_rows = sum(getattr(o, "numRowsTotal", 0) or 0 for o in ops)
            dropped = sum(getattr(o, "numRowsDroppedByWatermark", 0) or 0 for o in ops)
            dur = (p.durationMs or {}).get("triggerExecution")
            now = datetime.now(timezone.utc).replace(tzinfo=None)
            upsert("INSERT INTO stream_metrics (ts,query_name,batch_id,input_rows,input_rows_per_sec,"
                   "processed_rows_per_sec,duration_ms,state_rows,dropped_by_watermark) VALUES %s",
                   [(now, p.name, p.batchId, p.numInputRows, _f(p.inputRowsPerSecond), _f(p.processedRowsPerSecond),
                     dur, state_rows, dropped)])
        except Exception as e:      # le monitoring ne doit jamais casser le pipeline
            print(f"[listener] erreur métriques : {e}", flush=True)

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        print(f"[listener] requête terminée : {event.id} exception={event.exception}", flush=True)
