# Architecture, correspondance avec les exigences et justification des choix

## 1. Exigences et où elles sont couvertes

### Cahier des charges Smart Food Chain + consignes du cours
| Exigence | Réalisation | Fichier |
|---|---|---|
| Flux Kafka → Spark → base → supervision, Docker Compose, versions fixées, healthchecks, volumes | Kafka 3.8.0 · Spark 3.5.3 · PostgreSQL 16.4 · Grafana 11.2.0 | `docker-compose.yml` |
| Simulation capteurs température + GPS + météo (API) | 3 producteurs Python, scénarios d'anomalies, API Open-Meteo, itinéraires OSRM | `producers/` |
| Moyenne glissante | Fenêtre glissante 5 min / pas 1 min, event time + watermark | `spark/app/main.py` (requête 3) |
| Température hors plage selon le produit | Jointure **stream-static** avec le référentiel puis session par camion | `main.py: load_reference`, `session_aggregates` |
| Durée cumulée hors plage / tolérance | Somme SQL des durées de sessions dans la vue `exposure` | `postgres/init/01_schema.sql` |
| Porte ouverte (durée) | Fenêtre de session de 30 s et grille de gravité | `main.py: session_aggregates` |
| Capteur muet | Vue SQL `v_stale_vehicles` à partir de la dernière mesure | `postgres/init/01_schema.sql` |
| Alertes INFORMATION / AVERTISSEMENT / CRITIQUE | Une ligne par session finale; upsert idempotent avec identifiant stable | `main.py`, `sinks.py` |
| Plusieurs règles → niveau le plus élevé | Vue SQL `v_vehicle_status` (`MAX(severity_level)`) | `postgres/init/01_schema.sql` |
| Watermark, états, event time | Watermark 2 min ; agrégations par fenêtre de session | `config.py`, `main.py` |
| Checkpoint, reprise, garanties | Un checkpoint par requête; upsert PostgreSQL; alertes vers Kafka et Parquet | `main.py`, `sinks.py` |
| Monitoring | `StreamingQueryListener` → table `stream_metrics` → panneaux Grafana ; Spark UI | `metrics.py`, `grafana/` |
| Grafana provisionné | Datasource + dashboard JSON versionnés | `grafana/` |
| Jalons J1/J2/J3, rapport ≤ 10 p., soutenance 10+5+5 | Plan 4 jours dans le README racine ; notes de défense | `docs/DEFENSE.md` |

### Data Intelligence Platform
| Exigence | Réalisation |
|---|---|
| Databricks, Delta Lake, Medallion | Notebooks 01/02/03 (`databricks/notebooks`) |
| Catalogue `tp_decisionnel_dbx_Groupe_02`, schémas bronze/silver/gold, Volume `raw_landing`, SQL Warehouse | Notebook `00_setup_unity_catalog` + guide |
| 3 sources dont 1 avec problèmes de qualité | **Principale** : capteurs (doublons, casse, nulls, dates invalides, °F) · **API** : Open-Meteo · **CSV** : produits/véhicules/expéditions (+ GPS/OSRM, alertes) |
| Fait ≥ 1 000 lignes + ≥ 2 dimensions | `fact_temperature_minute` (≈ 7 000 lignes par jour d'historique) + 5 dimensions |
| Colonnes techniques | `_ingestion_date`, `_source_file`/`_source_api`, `_batch_id` |
| Silver : DateKey STRING→DATE, dédoublonnage, nulls→0.0, enrichissement par API | Notebook 02 (`dq_report` prouve les volumes rejetés / dédoublonnés) |
| Gold : dimensions + fait + relations + optimisation | Notebook 03 (`OPTIMIZE … ZORDER`, vue KPI) |
| Orchestration : 3 tâches, nom imposé, e-mail d'échec, 00:00 UTC | Databricks Workflows (`workflow_job.json` + guide) |
| Restitution | Databricks SQL Dashboards (`dashboard_queries.sql`) |

**Écart assumé sur « nulls → 0.0 »** : remplacer une température manquante par 0.0 serait une erreur métier (0 °C est une
mesure plausible pour le poisson ou la viande). Les températures nulles sont donc **rejetées** (`silver.sensor_rejected`) ;
la règle « null → 0.0 » est appliquée à `wind_speed` et `speed_kmh`. Justification à écrire dans le rapport.

## 2. Concepts du cours mobilisés (barème)
| Concept | Où | Remarque |
|---|---|---|
| Micro-batch (trigger 10 s) | toutes les requêtes | modèle par défaut; reprise des offsets et de l'état via checkpoint |
| Event time vs processing time | `to_timestamp("event_time")` | l'heure de la mesure, pas celle d'arrivée |
| Watermark | `withWatermark("event_time","2 minutes")` | données plus vieilles ignorées ; purge de l'état |
| Fenêtre glissante | requête 3 (`window(...,"5 minutes","1 minute")`) | moyenne mobile, mode **update** |
| Fenêtre fixe (tumbling) | Gold : `date_trunc("minute")` | agrégation à la minute, côté batch |
| Fenêtre de session | `session_window(..., "30 seconds")` | porte ouverte et température hors plage |
| Déduplication | `dropDuplicates(["vehicle_id", "event_time"])` + clé primaire SQL + dédoublonnage Silver | trois niveaux |
| Jointure stream-static | `load_reference` (diffusée/broadcast) | |
| Traitement avec état | Agrégations `session_window` avec watermark | pas d'état Python personnalisé |
| Modes de sortie | append (sessions finales et mesures), update (fenêtres glissantes) | `update` non supporté par `session_window` sous Spark 3.5.3 |
| Checkpoint | `/checkpoints/<requête>` (volume Docker) | offsets + états |
| Garanties de livraison | source rejouable + checkpoint + upsert PostgreSQL; clé d'alerte Kafka | chaque sink est rejouable; `foreachBatch` multi-sinks reste *at-least-once* |
| Sinks obligatoires | PostgreSQL + topic Kafka `alerts`; Parquet pour Databricks | topic et checkpoint séparés par requête |
| Monitoring | `StreamingQueryListener`, Spark UI, latence e2e | débit, durée de batch, taille d'état, lignes ignorées |
| Architecture driver / executors | master + 1 worker + driver (client mode) | |

## 3. Justification des choix technologiques

| Décision | Alternatives | Pourquoi ce choix |
|---|---|---|
| **Kafka** (broker de messages) | RabbitMQ, Redis Streams, Pulsar | Journal **durable et rejouable** par offsets : condition de la reprise par checkpoint; connecteur natif Spark. RabbitMQ supprime les messages consommés (pas de rejeu) ; Redis est limité par la mémoire ; Pulsar est plus lourd à opérer. |
| **KRaft** (sans ZooKeeper) | Kafka + ZooKeeper | Un conteneur de moins, ~500 Mo de RAM économisés, configuration plus simple. |
| **Spark Structured Streaming** | Spark DStreams, Flink, Storm, Kafka Streams | API DataFrame/SQL unifiée batch + streaming, event time/watermark/état intégrés, **même moteur que Databricks** (une seule compétence). DStreams est obsolète. Flink offre une latence plus faible mais n'est pas dans le cours et n'aide pas la partie Databricks. Kafka Streams est Java/Scala uniquement. |
| **Micro-batch** | Mode continu | Le continu est expérimental et ne convient pas à ces agrégations avec état ; une latence de quelques secondes suffit pour une chaîne du froid. |
| **PostgreSQL** (sans extension) | TimescaleDB, InfluxDB, Cassandra, MySQL | SQL complet, `INSERT … ON CONFLICT` pour l'**idempotence**, connecteur Grafana natif, très léger. Les volumes (4 camions, 1 mesure / 2 s) n'exigent pas une base de séries temporelles ; index `(véhicule, temps)` suffisants. |
| **Grafana** (supervision temps réel) | Streamlit, Power BI, Superset | Rafraîchissement 5 s, *provisioning* par fichiers (reproductible), carte GPS native. Power BI est orienté décisionnel/batch ; Streamlit demande du code d'interface. |
| **Databricks SQL Dashboards** (décisionnel) | Power BI, Tableau, Streamlit | Aucun connecteur ni installation, tables Gold directement interrogeables, compatible Free Edition. |
| **Docker Compose** | Installation native sous Windows | Spark sous Windows exige winutils/Hadoop (fragile) ; Compose = une commande, versions figées, reproductible. |
| **Spark master + 1 worker** | `local[*]` | Exigé par le cahier des charges et illustre driver/executors ; repli possible en `local[*]` si RAM insuffisante. |
| **Hybride local + Databricks** | Tout dans Databricks / tout en local | Free Edition ne joint pas le Kafka local (réseau sortant restreint) ; le local garde la démonstration temps réel, Databricks apporte Unity Catalog / Workflows / SQL exigés. |
| **Auto Loader** (Bronze) | `spark.read`, Airbyte, Kafka direct | Ingestion incrémentale par fichiers déposés, checkpoint, pas de relecture ; cohérent avec un flux de fichiers. `spark.read` est le repli (widget). Airbyte/Fivetran : environnement lourd inutile. |
| **Python + SDK Databricks** (upload) | CLI, upload manuel, Airbyte | 60 lignes, idempotent, scriptable ; le téléversement manuel reste possible. |
| **Databricks Workflows** | Airflow, cron, ADF | Natif (aucune installation), alerte e-mail et planification intégrées. |
| **Parquet exporté depuis Spark** | Delta local, JSON, CSV | Format colonnaire typé, lu nativement par Auto Loader, sink fichier exactly-once. |

## 4. Limites et choix de périmètre (à connaître pour la soutenance)
* **Non implémentés** : détection du capteur figé, dérive de température et données tardives comme alertes métier; le contrôle du silence est une vue SQL.
* **Non implémentés** (bonus) : modèle de ML, estimation de la durée de vie restante.
* **Référentiel statique** : chargé au démarrage (pas de rafraîchissement à chaud).
* **Sessions** : `session_window` en Spark 3.5.3 utilise `append`; chaque session arrive après le watermark, avec une latence de clôture d'environ 2 min 30 si le temps événementiel continue de progresser.
* **Fenêtres glissantes** : pas de déduplication préalable dans cette agrégation; un doublon peut légèrement peser sur la moyenne.
* **Multi-sinks** : PostgreSQL, Kafka et Parquet ne partagent pas de transaction; le checkpoint Spark ne garantit pas l'atomicité entre destinations.
* **Silence capteur** : `v_stale_vehicles` utilise une limite SQL fixe de 120 s et ne dépend pas d'un timeout d'état Spark.
* **Verrous Free Edition** : API externes impossibles depuis Databricks → appels faits en local ; un seul warehouse 2X-Small.
