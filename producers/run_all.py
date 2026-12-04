"""Lance capteurs, GPS et météo dans trois threads."""
import threading
import time

import gps
import sensors
import weather
from common import log


def guarded(fn, name):
    def wrapper(): # relance le thread en cas d'erreur, avec délai de 5 s
        while True:
            try:
                fn()
            except Exception as e:
                log.exception("Thread %s en erreur (%s), redémarrage dans 5 s", name, e)
                time.sleep(5)
    return wrapper


if __name__ == "__main__":
    for fn, name in ((weather.run, "weather"), (gps.run, "gps"), (sensors.run, "sensors")):
        threading.Thread(target=guarded(fn, name), daemon=True, name=name).start()
        time.sleep(2)           # la météo démarre en premier pour alimenter la température extérieure
    while True:
        time.sleep(60)
