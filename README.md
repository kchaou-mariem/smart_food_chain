# Smart Food Chain — Plateforme temps réel + décisionnelle (Kafka · Spark · PostgreSQL · Grafana · Databricks)

Projet fusionné : **Analyse de données en temps réel** (surveillance de la chaîne du froid) et
**Data Intelligence Platform** (architecture Medallion Bronze → Silver → Gold sur Databricks).

```
 LOCAL (Docker Compose)                                          DATABRICKS (Free Edition)
┌───────────────────────────────────────────────────┐          ┌───────────────────────────────────┐
│ Producteurs Python : capteurs · GPS(OSRM) · météo │          │ Volume raw_landing                │
│        │ JSON                                     │          │   │ Auto Loader (cloudFiles)      │
│        ▼                                          │          │   ▼                               │
│ Kafka (KRaft) : temperature · gps · weather       │          │ BRONZE ─► SILVER ─► GOLD (étoile) │
│        │                                          │          │   │                               │
│        ▼                                          │          │   ▼                               │
│ Spark Structured Streaming (master + worker)      │ upload   │ SQL Warehouse + Dashboard SQL     │
│  ├─► PostgreSQL ─► Grafana  (couche RAPIDE)       │ (script) │ Workflow 3 tâches · 00:00 UTC     │
│  └─► Parquet (landing/) ──────────────────────────┼─────────►│ e-mail en cas d'échec             │
└───────────────────────────────────────────────────┘          └───────────────────────────────────┘
```

* **Couche rapide (locale)** : détection en quelques secondes, alertes, supervision Grafana.
* **Couche décisionnelle (Databricks)** : historique, qualité des données, modèle en étoile, dashboard.
  Databricks Free Edition ne peut pas lire un Kafka local ; Spark exporte donc des fichiers Parquet, un script les
  envoie dans le Volume Unity Catalog, et Auto Loader les ingère.

Documentation : [`docs/ARCHITECTURE_ET_CHOIX.md`](docs/ARCHITECTURE_ET_CHOIX.md) (justification des choix, correspondance
cours/exigences) · [`docs/GUIDE_DATABRICKS.md`](docs/GUIDE_DATABRICKS.md) · [`docs/DEFENSE.md`](docs/DEFENSE.md) (comprendre et défendre).

---

## 1. Prérequis (Windows)

| Élément | Votre version | Statut |
|---|---|---|
| WSL 2 | 2.7.8.0 | OK |
| Docker Desktop (moteur) | 29.5.3 | OK — backend **WSL 2** activé |
| Python (hôte) | 3.10.11 | OK — **uniquement** pour le script d'upload Databricks |
| RAM | 8 Go minimum | Les conteneurs utilisent ~4–5 Go |
| Disque | ~6 Go libres | images Docker + volumes |
| Accès internet | oui | construction des images, API Open-Meteo / OSRM |

**Limiter la mémoire de WSL (recommandé)** : copiez `docs/wslconfig.example` vers `C:\Users\<vous>\.wslconfig`, puis :
```powershell
wsl --shutdown
```
Relancez Docker Desktop.

## 2. Installation et lancement

```powershell
cd C:\chemin\vers\smart-food-chain
Copy-Item .env.example .env
# Personnalisez les mots de passe dans .env avant le lancement
docker compose up -d --build
```
Si PostgreSQL contient déjà un ancien schéma, appliquez la migration avant de laisser Spark traiter les alertes :
```powershell
docker compose exec -T postgres psql -U sfc -d smartfoodchain -f /docker-entrypoint-initdb.d/02_session_migration.sql
```
Pour une base existante, appliquez aussi la vue d'alerte précoce :
```powershell
docker compose exec -T postgres psql -U sfc -d smartfoodchain -f /docker-entrypoint-initdb.d/03_early_alerts.sql
```
La vue `v_current_anomalies` expose les anomalies récentes dès la réception des mesures; le panneau Grafana dédié se rafraîchit toutes les 5 secondes. Les alertes définitives de session restent inchangées et sont toujours publiées après fermeture de la session.
La première construction télécharge les images (Kafka, Spark, PostgreSQL, Grafana) : 5 à 15 minutes. Ensuite :
```powershell
docker compose ps                  # tous les services doivent être "running" (kafka-init : "exited 0", normal)
docker compose logs -f spark-app   # attendre "=== requêtes Spark démarrées ==="  (Ctrl+C pour quitter les logs)
docker compose logs -f producers   # scénarios d'anomalies, météo, routes GPS
```
Une installation neuve exécute automatiquement ce script. Si l'ancienne table `exposure` existait, elle est conservée sous `exposure_legacy`.

| Interface | URL | Accès |
|---|---|---|
| **Grafana** (dashboard principal) | http://localhost:3000 | admin / admin |
| Spark UI (requêtes, états, batchs) | http://localhost:4040 | — |
| Spark Master | http://localhost:8080 | — |
| Spark Worker | http://localhost:8081 | — |
| PostgreSQL | localhost:5432 | sfc / sfc_password / base `smartfoodchain` |

## 3. Vérifier que tout fonctionne

```powershell
# a) Messages dans Kafka
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic temperature --max-messages 5
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic alerts --from-beginning --max-messages 5

# b) Données dans PostgreSQL
docker compose exec postgres psql -U sfc -d smartfoodchain -c "SELECT * FROM v_vehicle_status;"
docker compose exec postgres psql -U sfc -d smartfoodchain -c "SELECT * FROM v_current_anomalies ORDER BY duree_sec DESC;"
docker compose exec postgres psql -U sfc -d smartfoodchain -c "SELECT count(*) FROM measurements;"
docker compose exec postgres psql -U sfc -d smartfoodchain -c "SELECT severity, vehicle_id, event_type, status, details FROM alerts ORDER BY updated_at DESC LIMIT 10;"

# c) Fichiers exportés pour Databricks (apparaissent après ~1 minute)
dir landing\kafka
```
Dans Grafana, le dashboard « Smart Food Chain - Supervision temps réel » s'ouvre par défaut (rafraîchi toutes les 5 s).

## 4. Démonstration : provoquer des anomalies

Des anomalies aléatoires sont déjà injectées toutes les 7 minutes. Pour la soutenance, déclenchez-les à la demande :
```powershell
docker compose exec producers python inject.py TRK-01 door_open 360          # porte ouverte 6 min
```
Le référentiel ne contient que les camions `TRK-01..04`. Spark 3.5.3 n'accepte pas le mode `update` pour l'agrégation
`session_window` : le mode `append` publie donc chaque session une fois après 30 s sans mesure correspondante et le
watermark de 2 min. Le watermark progresse avec les mesures : sans nouveau temps événementiel, Spark ne peut pas finaliser
une session.

Pour le prototype console sous PowerShell :
```powershell
$env:ALERT_SINK = "console"
docker compose up -d --force-recreate spark-app
```
Pour revenir au mode normal, retirez cette variable (`Remove-Item Env:ALERT_SINK`) puis recréez `spark-app`.
Le mode par défaut `kafka` conserve les sorties PostgreSQL, Parquet et le topic Kafka `alerts`.

## 5. Test de reprise après panne (checkpoint)

```powershell
docker compose kill spark-app        # simule un crash brutal
docker compose start spark-app       # (si Docker ne l'a pas déjà redémarré)
docker compose logs -f spark-app     # le job repart des offsets/états des checkpoints
docker compose exec postgres psql -U sfc -d smartfoodchain -c "SELECT vehicle_id, event_time, count(*) FROM measurements GROUP BY 1,2 HAVING count(*)>1;"   # doit renvoyer 0 ligne
```

## 6. Partie décisionnelle (Databricks) — résumé

Détails complets : [`docs/GUIDE_DATABRICKS.md`](docs/GUIDE_DATABRICKS.md).
```powershell
# 1) Historique pour atteindre >= 1 000 lignes de faits sans attendre (3 jours de mesures)
docker compose run --rm --no-deps producers python generate_history.py --days 3

# 2) Environnement Python hôte (une seule fois)
py -3.10 -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r tools\requirements.txt
copy tools\databricks.env.example tools\databricks.env     # puis renseigner HOST, TOKEN, CATALOG

# 3) Envoi vers le Volume Unity Catalog (à relancer quand on veut pousser de nouvelles données live)
python tools\upload_to_databricks.py
```
Puis dans Databricks : notebook `00_setup_unity_catalog` (avant l'upload, pour créer le Volume), notebooks 01 → 03,
Workflow `Workflow_SmartFoodChain_ETL_Groupe_XX`, dashboard SQL.

## 7. Arrêt et réinitialisation

```powershell
docker compose stop            # arrêt (données conservées)
docker compose start           # reprise
docker compose down            # supprime les conteneurs, garde les volumes (données, checkpoints)
docker compose down -v         # RESET COMPLET : supprime aussi base, Kafka, checkpoints
Remove-Item landing\kafka, landing\alerts, landing\.uploaded.json -Recurse -Force -ErrorAction SilentlyContinue   # vider l'export
```
Après un `down -v`, supprimez aussi `landing\` (les checkpoints Spark et les fichiers doivent rester cohérents).

## 8. Dépannage

| Symptôme | Cause / solution |
|---|---|
| `spark-app` redémarre en boucle | `docker compose logs spark-app` ; vérifier Kafka (`docker compose ps`). Si le checkpoint est corrompu après changement de code : `docker compose down -v` |
| Pas de données dans Grafana | Attendre 30–60 s ; vérifier `docker compose logs producers` ; requête `SELECT count(*) FROM measurements` |
| « Initial job has not accepted any resources » | Le worker n'a pas démarré ou RAM insuffisante : `docker compose logs spark-worker`, voir `.wslconfig` |
| Météo/GPS en repli | Pas d'accès à Open-Meteo/OSRM : le projet continue (température extérieure 20 °C, routes en ligne droite) |
| Schéma PostgreSQL modifié sans effet | Les scripts `postgres/init` ne s'exécutent qu'à la première création : `docker compose down -v` |
| Mémoire saturée | Réduire `SIM_INTERVAL_SEC` n'aide pas ; fermer d'autres applications, vérifier `.wslconfig` |
| Port déjà utilisé (3000, 5432, 8080…) | Modifier la partie gauche du mapping dans `docker-compose.yml` (`"3001:3000"`) |
