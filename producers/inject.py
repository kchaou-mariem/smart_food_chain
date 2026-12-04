"""Injecte un scénario d'anomalie à la demande (démo).

Exemple : docker compose exec producers python inject.py TRK-01 door_open 360
Scénarios : door_open | compressor_failure | heatwave | stuck_sensor | dropout
"""
import json
import sys

from sim_core import SCENARIOS

if len(sys.argv) != 4 or sys.argv[2] not in SCENARIOS:
    sys.exit(__doc__)
with open("/control/scenarios.jsonl", "a") as f:
    f.write(json.dumps({"vehicle_id": sys.argv[1].upper(), "scenario": sys.argv[2], "duration": int(sys.argv[3])}) + "\n")
print("Scénario enregistré.")
