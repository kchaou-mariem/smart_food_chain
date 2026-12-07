# Producteurs : simulation des capteurs

Ce dossier contient la partie **producteur** de Smart Food Chain. Elle simule quatre camions frigorifiques (température, position GPS, météo) et publie les messages dans **Apache Kafka**. Spark les consomme ensuite (voir `spark/README.md`).

## Rôle des fichiers

| Fichier | Rôle |
|---|---|
| `run_all.py` | Point d'entrée : lance `weather`, `gps` et `sensors` dans trois threads et relance un thread après 5 s s'il plante |
| `sensors.py` | Producteur de températures : un message par camion toutes les 2 s vers le topic `temperature` |
| `gps.py` | Positions des camions le long d'itinéraires réels (OSRM) vers le topic `gps` |
| `weather.py` | Température extérieure (API Open-Meteo) vers le topic `weather` |
| `sim_core.py` | Bibliothèque : modèle thermique (`VehicleSim`), scénarios de panne, construction des messages (`build_payloads`), lecture des référentiels (`load_ref`) |
| `common.py` | Outils partagés : création du producteur Kafka avec reconnexion, fonction d'envoi `send`, dictionnaire partagé `SHARED` (température extérieure) |
| `inject.py` | Déclenche un scénario de panne à la demande (démonstration) |
| `generate_history.py` | Génère un historique de données avec le même modèle (`sim_core.py`) |
| `Dockerfile`, `requirements.txt` | Image Python 3.11 et dépendances ; la commande par défaut est `python run_all.py` |

## Fonctionnement

```
run_all.py ──┬─ weather.py ── toutes les 300 s ──▶ topic weather
             │        └── écrit ext_temp dans SHARED (common.py)
             ├─ gps.py ────── toutes les 5 s ────▶ topic gps
             └─ sensors.py ── toutes les 2 s ────▶ topic temperature
                      ▲  lit SHARED (température extérieure)
                      └  lit /control/scenarios.jsonl (écrit par inject.py)
```

1. `run_all.py` démarre les threads dans l'ordre `weather`, `gps`, `sensors` (2 s d'écart) pour que la météo soit disponible avant les capteurs.
2. `sensors.py` crée un `VehicleSim` par camion (consigne = milieu de la plage du produit transporté).
3. À chaque cycle, il calcule la température avec `sim.step()`, construit le JSON avec `build_payloads()` et l'envoie avec `send()` (clé = `vehicle_id`).

## Modèle thermique

La température se rapproche d'une consigne selon une loi du 1er ordre :

```
T = T + (consigne - T) × dt / tau
```

À la valeur envoyée s'ajoutent une oscillation lente (±0,2 °C sur 2 h) et un bruit gaussien (σ = 0,1 °C).

## Scénarios

| Scénario | Durée | Consigne / tau | Effet |
|---|---|---|---|
| `door_open` | 4 à 7 min | max(extérieur, cible + 8) / 240 s | Montée rapide, `door_open = true` |
| `compressor_failure` | 20 à 30 min | cible + 15 / 6000 s | Dérive lente, environ +1,5 °C par 10 min |
| `heatwave` | 15 à 20 min | cible + 6 / 1800 s | Montée modérée et durable |
| `stuck_sensor` | 4 à 7 min | inchangé | Valeur figée |
| `dropout` | 5 à 7 min | inchangé | Aucun message envoyé |

Un scénario automatique démarre toutes les 420 s (le premier après 2 min) sur un camion libre. Les valeurs de `tau` sont des paramètres choisis pour obtenir une dynamique réaliste, pas des valeurs calculées.

## Données volontairement dégradées

`build_payloads()` abîme une partie des messages pour tester le nettoyage de Spark :

| Défaut | Fréquence |
|---|---|
| Casse incohérente (`trk-01`) | 1 % |
| Température manquante | 0,5 % |
| Date invalide | 0,5 % |
| Température en Fahrenheit | 1 % |
| Doublon | 2 % |
| Message en retard de 35 à 90 s | 0,5 % |
| Message en retard de 3 à 5 min | 0,1 % |

Exemple de message sur le topic `temperature` :

```json
{"sensor_id":"S-TRK-01","vehicle_id":"TRK-01","event_time":"2026-12-05 10:00:02",
 "date_key":"20261205","temperature":4.18,"unit":"C","door_open":false}
```

## Configuration (fichier `.env`)

| Variable | Défaut | Rôle |
|---|---|---|
| `KAFKA_BOOTSTRAP` | `kafka:9092` | Adresse du broker Kafka |
| `SIM_INTERVAL_SEC` | `2` | Cadence des mesures de température |
| `GPS_INTERVAL_SEC` | `5` | Cadence des positions GPS |
| `GPS_SPEEDUP` | `10` | Accélération des trajets GPS |
| `WEATHER_POLL_SEC` | `300` | Fréquence d'appel de l'API météo |
| `AUTO_SCENARIOS` | `true` | Active les pannes automatiques |
| `AUTO_INTERVAL_SEC` | `420` | Intervalle entre deux pannes automatiques |
| `OSRM_URL` | `https://router.project-osrm.org` | Service d'itinéraires |
| `REF_DIR` | `/data/ref` | Dossier des référentiels (`products.csv`, `vehicles.csv`, `shipments.csv`) |

## Utilisation

```bash
# Lancer toute la plateforme
docker compose up -d --build

# Suivre les producteurs
docker compose logs -f producers

# Déclencher une panne à la demande (camion, scénario, durée en secondes)
docker compose exec producers python inject.py TRK-01 door_open 360

# Lire quelques messages du topic temperature
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 --topic temperature --max-messages 5
```

Scénarios disponibles : `door_open`, `compressor_failure`, `heatwave`, `stuck_sensor`, `dropout`.

## Points d'attention

- `weather.py` et `sensors.py` communiquent par le dictionnaire `SHARED` (en mémoire, même processus). Si l'API météo est indisponible, les capteurs utilisent 20 °C par défaut.
- `inject.py` est un autre processus : il écrit dans `/control/scenarios.jsonl` (volume Docker `producer_control`), lu par `sensors.py` au cycle suivant.
- Le scénario `door_open` automatique dure 4 à 7 min. Pour obtenir une porte ouverte plus courte, utilisez `inject.py` avec la durée voulue.
