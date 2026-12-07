# Spark Structured Streaming : le consommateur

Ce dossier contient la partie **consommateur** de Smart Food Chain. Spark lit les topics Kafka, nettoie les mesures, calcule des fenêtres temporelles, détecte les alertes et écrit les résultats dans PostgreSQL (lu par Grafana), en Parquet et dans le topic `alerts`.

## Rôle des fichiers

| Fichier | Rôle |
|---|---|
| `app/main.py` | Définit et démarre les 6 requêtes de streaming (lecture, nettoyage, fenêtres, sessions) |
| `app/sinks.py` | Fonctions d'écriture `foreachBatch` vers PostgreSQL, Parquet et Kafka |
| `app/db.py` | Connexion PostgreSQL et écriture par lots avec `ON CONFLICT` |
| `app/metrics.py` | `MetricsListener` : enregistre dans `stream_metrics` les indicateurs de chaque micro-batch |
| `app/config.py` | Paramètres lus dans les variables d'environnement |
| `Dockerfile` | Image Spark 3.5.3 (Java 17, Python 3) avec le connecteur Kafka et `psycopg2` |

## Les six requêtes

| Requête | Trigger | Rôle | Destination |
|---|---|---|---|
| `raw_export` | 60 s | Copie brute des topics `temperature`, `gps` et `weather` | Parquet (`/landing`) |
| `measurements` | 10 s | Nettoyage et dédoublonnage des mesures | Table `measurements` |
| `windows` | 10 s | Moyenne, min, max, écart-type sur fenêtre glissante | Table `window_stats` |
| `door_sessions` | 10 s | Sessions « porte ouverte » | Table `alerts`, Parquet, topic `alerts` |
| `temperature_sessions` | 10 s | Sessions « température hors plage » | Table `alerts`, Parquet, topic `alerts` |
| `gps_weather` | 10 s | Positions et météo | Tables `gps_positions`, `weather_obs` |

Chaque requête lit Kafka avec son propre consommateur et possède son propre dossier de checkpoint.

## Nettoyage (`clean_temperature` dans `main.py`)

| Problème | Traitement |
|---|---|
| Casse du `vehicle_id` | majuscules et suppression des espaces |
| Date invalide | conversion en timestamp impossible, ligne rejetée |
| Température manquante | ligne rejetée |
| Fahrenheit | conversion `(T - 32) × 5 / 9` |
| `door_open` manquant | valeur `false` |
| Valeur aberrante | filtre entre -50 et 80 °C |
| Doublon | `dropDuplicates` sur `vehicle_id` et `event_time` |

Les mesures sont ensuite jointes au référentiel (`broadcast`) pour connaître la plage `t_min` / `t_max` du produit transporté.

## Notions clés

- **Watermark (2 min)** : seuil de temps égal au plus grand `event_time` reçu moins 2 minutes. Il fixe le retard toléré, supprime automatiquement l'état plus ancien et décide quand une fenêtre ou une session est définitive. Il est déclaré une seule fois, avec `withWatermark("event_time", WATERMARK)`.
- **Fenêtre glissante (5 min, pas de 1 min)** : requête `windows`, mode `update`. Une ligne par camion et par fenêtre, mise à jour par `ON CONFLICT (vehicle_id, window_start) DO UPDATE`.
- **Fenêtre de session (écart de 30 s)** : requêtes `door_sessions` et `temperature_sessions`, mode `append`. Une alerte est écrite une seule fois, à la fermeture de la session, soit environ 2 min 30 s après la fin de l'épisode. Le statut est donc toujours `CLOSED`.
- **État** : mémoire de Spark entre deux batchs (clés de dédoublonnage, fenêtres ouvertes, sessions en cours). Sa taille est suivie dans `stream_metrics.state_rows`.

### Durée et gravité des alertes

La durée d'une session est `dernier événement - premier événement`. Pour la température, l'écart vaut `max(t_min - T, T - t_max, 0)` et la session retient l'écart maximal.

| Type | Information | Avertissement | Critique |
|---|---|---|---|
| Porte ouverte | durée < 120 s | 120 s à 300 s | durée > 300 s |
| Température hors plage | écart < 1 °C et durée < 120 s | écart ≥ 1 °C ou durée ≥ 120 s | écart > 3 °C ou durée > 600 s |

## Tolérance aux pannes

- **Checkpoints** : un dossier par requête dans `/checkpoints` (`raw_export`, `measurements_v2`, `windows`, `door_sessions`, `temperature_sessions`, `gps_weather`). Ils contiennent les offsets Kafka lus, les batchs validés et l'état.
- **Reprise** : après un incident, Spark rejoue le dernier batch non validé. Les écritures PostgreSQL sont idempotentes (`ON CONFLICT`), donc sans doublon.
- **Redémarrage** : le service `spark-app` redémarre automatiquement en cas d'échec.
- **Changement de logique** : si vous modifiez une requête avec état (fenêtre, dédoublonnage), changez ou supprimez son checkpoint, sinon Spark peut refuser de démarrer (d'où le nom `measurements_v2`).

## Monitoring

`MetricsListener` écrit après chaque micro-batch une ligne dans `stream_metrics` : débit, durée, taille de l'état (`state_rows`) et lignes ignorées par le watermark (`dropped_by_watermark`). Une erreur d'enregistrement est affichée sans interrompre le pipeline. Ces données alimentent les panneaux de monitoring de Grafana.

## Configuration (fichier `.env`)

| Variable | Défaut | Rôle |
|---|---|---|
| `KAFKA_BOOTSTRAP` | `kafka:9092` | Broker Kafka |
| `POSTGRES_HOST`, `POSTGRES_DB`, `POSTGRES_USER`, `POSTGRES_PASSWORD` | `postgres`, `smartfoodchain`, `sfc`, `sfc_password` | Connexion PostgreSQL |
| `WATERMARK_DELAY` | `2 minutes` | Retard toléré |
| `TRIGGER_INTERVAL` | `10 seconds` | Fréquence des micro-batchs |
| `RAW_EXPORT_INTERVAL` | `60 seconds` | Fréquence de l'export brut |
| `CHECKPOINT_DIR` | `/checkpoints` | Dossier des checkpoints |
| `LANDING_DIR` | `/landing` | Dossier des fichiers Parquet |
| `REF_DIR` | `/data/ref` | Référentiels (`products.csv`, `vehicles.csv`, `shipments.csv`) |
| `ALERT_SINK` | `kafka` | Destination d'envoi des alertes |

`SESSION_GAP` (30 s) est défini directement dans `app/config.py`.

## Utilisation

```bash
# Lancer toute la plateforme (Kafka, PostgreSQL, Spark, producteurs, Grafana)
docker compose up -d --build

# Suivre l'application Spark
docker compose logs -f spark-app

# Vérifier les alertes dans PostgreSQL
docker compose exec postgres psql -U sfc -d smartfoodchain \
  -c "SELECT * FROM alerts ORDER BY 1 DESC LIMIT 5;"

# Vérifier la santé du pipeline
docker compose exec postgres psql -U sfc -d smartfoodchain \
  -c "SELECT * FROM stream_metrics ORDER BY ts DESC LIMIT 10;"
```

Pour repartir de zéro, arrêtez les services (`docker compose down`) puis supprimez le volume `spark_checkpoints` (voir `docker volume ls`).

## Limites connues

- Les alertes n'apparaissent qu'après la fermeture de la session (mode `append`) : Spark 3.5.3 n'autorise pas le mode `update` avec `session_window`.
- Aucune règle dédiée pour le capteur figé (`stuck_sensor`) ni pour le capteur muet (`dropout`) : une alerte n'est produite que si la valeur figée sort de la plage.
- Le topic `alerts` est alimenté mais aucun service ne le consomme encore (piste : notifications).
